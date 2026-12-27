use crate::persistence::{LockGuard, read_json_records, write_json_private};
pub(crate) use crate::protocol::{Capability, Consumer};
use crate::state::StatusStore;
use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub(crate) const SUPPORTED_PROTOCOL_MAJOR: u16 = crate::protocol::PROTOCOL_VERSION;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RemoveOutcome {
    Removed,
    Missing,
}

impl Consumer {
    pub fn new(
        name: impl Into<String>,
        capabilities: Vec<Capability>,
        sink: Option<String>,
    ) -> io::Result<Self> {
        let consumer = Self {
            name: name.into(),
            protocol: SUPPORTED_PROTOCOL_MAJOR,
            capabilities,
            sink,
        };
        consumer.validate()?;
        Ok(consumer)
    }

    pub fn validate(&self) -> io::Result<()> {
        validate_name(&self.name)?;
        validate_protocol(self.protocol)?;
        validate_capabilities(&self.capabilities)?;
        validate_sink(self.sink.as_deref())
    }
}

#[derive(Deserialize)]
struct ConsumerProtocolRecord {
    protocol: u16,
}

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConsumerRegistration {
    #[serde(flatten)]
    pub consumer: Consumer,
    #[serde(default)]
    pub registration_id: Option<[u8; 16]>,
}

pub(crate) struct ConsumerSnapshot {
    pub registrations: Vec<ConsumerRegistration>,
    pub problems: Vec<String>,
}

impl ConsumerSnapshot {
    pub(crate) fn into_parts(self) -> (Vec<Consumer>, Vec<String>) {
        let consumers = self
            .registrations
            .into_iter()
            .map(|registration| registration.consumer)
            .collect();
        (consumers, self.problems)
    }
}

pub(crate) struct ConsumerStore {
    root: PathBuf,
    consumers_dir: PathBuf,
    lock_path: PathBuf,
}

impl ConsumerStore {
    pub(crate) fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref();
        let consumers_dir = root.join("consumers");
        crate::paths::ensure_private_dir(root)?;
        crate::paths::ensure_private_dir(&consumers_dir)?;
        Ok(Self {
            root: root.to_path_buf(),
            lock_path: root.join("consumers.lock"),
            consumers_dir,
        })
    }

    fn lock(&self) -> io::Result<LockGuard> {
        LockGuard::acquire(&self.lock_path)
    }

    fn consumer_path(&self, name: &str) -> PathBuf {
        self.consumers_dir.join(format!("{name}.json"))
    }

    pub(crate) fn register(&self, consumer: &Consumer) -> io::Result<()> {
        consumer.validate()?;
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(io::Error::other)?;
        let registration = ConsumerRegistration {
            consumer: consumer.clone(),
            registration_id: Some(id),
        };

        let _guard = self.lock()?;
        write_json_private(&self.consumer_path(&consumer.name), &registration)?;
        self.clear_retry_state(&consumer.name);
        Ok(())
    }

    pub(crate) fn get(&self, name: &str) -> io::Result<Option<Consumer>> {
        validate_name(name)?;
        let _guard = self.lock()?;
        match fs::read(self.consumer_path(name)) {
            Ok(bytes) => Ok(serde_json::from_slice::<Consumer>(&bytes).ok()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn remove(&self, name: &str) -> io::Result<RemoveOutcome> {
        validate_name(name)?;
        let _guard = self.lock()?;
        match fs::remove_file(self.consumer_path(name)) {
            Ok(()) => {
                self.clear_retry_state(name);
                Ok(RemoveOutcome::Removed)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(RemoveOutcome::Missing),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn snapshot(&self) -> io::Result<ConsumerSnapshot> {
        self.with_snapshot(None, Ok)
    }

    // Retry claims, writes and resets acquire consumers.lock before status.lock.
    pub(crate) fn with_snapshot<T>(
        &self,
        deadline: Option<Instant>,
        use_snapshot: impl FnOnce(ConsumerSnapshot) -> io::Result<T>,
    ) -> io::Result<T> {
        let _guard = deadline.map_or_else(
            || self.lock(),
            |deadline| LockGuard::acquire_until(&self.lock_path, deadline),
        )?;
        self.read_all_locked().and_then(use_snapshot)
    }

    pub(crate) fn list(&self) -> io::Result<Vec<Consumer>> {
        let snapshot = self.snapshot()?;
        if !snapshot.problems.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                snapshot.problems.join("; "),
            ));
        }
        Ok(snapshot.into_parts().0)
    }

    #[cfg(test)]
    pub(crate) fn requested_capabilities(
        &self,
        capability: Capability,
    ) -> io::Result<Vec<Consumer>> {
        Ok(self
            .list()?
            .into_iter()
            .filter(|consumer| consumer.capabilities.contains(&capability))
            .collect())
    }

    pub(crate) fn parse_problems(&self) -> io::Result<Vec<String>> {
        Ok(self.snapshot()?.problems)
    }

    pub(crate) fn registered_protocols(&self) -> io::Result<Vec<u16>> {
        let _guard = self.lock()?;
        let scanned = read_json_records(&self.consumers_dir, "consumer", |_, bytes| {
            serde_json::from_slice::<ConsumerProtocolRecord>(bytes)
                .map(|record| record.protocol)
                .map_err(|e| e.to_string())
        })?;
        let mut protocols: Vec<u16> = scanned
            .records
            .into_iter()
            .map(|(_, protocol)| protocol)
            .collect();
        protocols.sort_unstable();
        protocols.dedup();
        Ok(protocols)
    }

    fn clear_retry_state(&self, consumer: &str) {
        let cleared =
            StatusStore::open(&self.root).and_then(|store| store.forget_sink_state(consumer));
        if let Err(e) = cleared {
            eprintln!("problem: failed to clear the sink state of {consumer}: {e}");
        }
    }

    fn read_all_locked(&self) -> io::Result<ConsumerSnapshot> {
        let scanned = read_json_records(&self.consumers_dir, "consumer", |path, bytes| {
            let registration = serde_json::from_slice::<ConsumerRegistration>(bytes)
                .map_err(|e| format!("failed to parse consumer record {}: {e}", path.display()))?;
            let consumer = &registration.consumer;
            consumer
                .validate()
                .map_err(|e| format!("invalid consumer record {}: {e}", path.display()))?;
            if path.file_stem() != Some(std::ffi::OsStr::new(&consumer.name)) {
                return Err(format!(
                    "invalid consumer record {}: filename does not match consumer name {:?}",
                    path.display(),
                    consumer.name
                ));
            }
            Ok(registration)
        })?;
        Ok(ConsumerSnapshot {
            registrations: scanned
                .records
                .into_iter()
                .map(|(_, registration)| registration)
                .collect(),
            problems: scanned.problems,
        })
    }
}

fn validate_name(name: &str) -> io::Result<()> {
    let mut chars = name.chars();
    let starts_ok = matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c.is_ascii_digit());
    let rest_ok =
        chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-');
    if starts_ok && rest_ok {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "invalid consumer name {name:?}: must start with a lowercase ASCII letter or digit and contain only lowercase ASCII letters, digits, '_', or '-'"
            ),
        ))
    }
}

fn validate_protocol(protocol: u16) -> io::Result<()> {
    if protocol == SUPPORTED_PROTOCOL_MAJOR {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported protocol major: {protocol}"),
        ))
    }
}

fn validate_capabilities(capabilities: &[Capability]) -> io::Result<()> {
    if capabilities.is_empty() {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "consumer must request at least one capability",
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn redact_sink_url(sink: &str) -> String {
    if let Ok(uri) = sink.parse::<ureq::http::Uri>()
        && let (Some(scheme), Some(host)) = (uri.scheme_str(), uri.host())
    {
        let path = uri.path();
        return uri.port_u16().map_or_else(
            || format!("{scheme}://{host}{path}"),
            |port| format!("{scheme}://{host}:{port}{path}"),
        );
    }
    let without_fragment = sink.split('#').next().unwrap_or(sink);
    let without_query = without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment);
    if let Some((scheme, rest)) = without_query.split_once("://") {
        let (authority, path) = rest
            .find('/')
            .map_or((rest, ""), |slash| (&rest[..slash], &rest[slash..]));
        let host = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        return format!("{scheme}://{host}{path}");
    }
    let (prefix, path) = without_query
        .find('/')
        .map_or((without_query, ""), |slash| {
            (&without_query[..slash], &without_query[slash..])
        });
    let clean_prefix = prefix.rsplit_once('@').map_or(prefix, |(_, host)| host);
    format!("{clean_prefix}{path}")
}

fn validate_sink(sink: Option<&str>) -> io::Result<()> {
    let Some(sink) = sink else {
        return Ok(());
    };
    let uri = sink.parse::<ureq::http::Uri>().map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid sink URL {}: {e}", redact_sink_url(sink)),
        )
    })?;
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('@'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "sink URL must not include userinfo credentials: {}",
                redact_sink_url(sink)
            ),
        ));
    }
    match (uri.scheme_str(), uri.authority(), uri.host()) {
        (Some(scheme), Some(_), Some(_)) if scheme.eq_ignore_ascii_case("https") => Ok(()),
        (Some(scheme), Some(_), Some(host))
            if scheme.eq_ignore_ascii_case("http") && is_loopback_host(host) =>
        {
            Ok(())
        }
        (Some(scheme), Some(_), Some(_)) if scheme.eq_ignore_ascii_case("http") => {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "remote sink must use HTTPS; HTTP is allowed only for loopback: {}",
                    redact_sink_url(sink)
                ),
            ))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "sink must be an absolute HTTP(S) URL: {}",
                redact_sink_url(sink)
            ),
        )),
    }
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host)
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    static NEXT_TEMP_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    fn temp_root() -> PathBuf {
        // The counter keeps parallel tests from sharing a store within one clock tick.
        let id = NEXT_TEMP_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hooklinesinker-consumers-test-{}-{nanos}-{id}",
            std::process::id()
        ))
    }

    fn store() -> ConsumerStore {
        ConsumerStore::open(temp_root()).unwrap()
    }

    fn consumer(name: &str, capabilities: &[&str], sink: Option<&str>) -> Consumer {
        Consumer {
            name: name.to_string(),
            protocol: SUPPORTED_PROTOCOL_MAJOR,
            capabilities: capabilities
                .iter()
                .map(|capability| match *capability {
                    "status" => Capability::Status,
                    other => panic!("unsupported test capability {other}"),
                })
                .collect(),
            sink: sink.map(str::to_string),
        }
    }

    #[test]
    fn invalid_names_are_rejected() {
        let store = store();
        for bad in ["Juggler", "", "-juggler", "bad.name"] {
            let err = store
                .register(&consumer(bad, &["status"], None))
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            let message = err.to_string();
            assert!(
                message.contains("lowercase ASCII") && message.contains("'-'"),
                "missing allowed-syntax hint: {message}"
            );
        }
        assert_eq!(store.list().unwrap(), [] as [crate::protocol::Consumer; 0]);
    }

    #[test]
    fn invalid_sink_scheme_is_rejected() {
        let store = store();
        for sink in [
            "ftp://example.com",
            "http://",
            "https:///hook",
            "http://example.com/hook",
            "http://192.0.2.1/hook",
        ] {
            assert!(
                store
                    .register(&consumer("juggler", &["status"], Some(sink)))
                    .is_err(),
                "accepted {sink}"
            );
        }
    }

    #[test]
    fn sink_urls_with_userinfo_credentials_are_rejected_without_leaking_secrets() {
        let store = store();
        for sink in [
            "http://alice:supersecret@127.0.0.1:7483/hook",
            "https://alice:supersecret@example.com/hook?token=querysecret",
            "https://onlytoken@example.com/hook",
            "https://@example.com/hook",
        ] {
            let err = store
                .register(&consumer("juggler", &["status"], Some(sink)))
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            let message = err.to_string();
            assert!(
                !message.contains("alice")
                    && !message.contains("supersecret")
                    && !message.contains("onlytoken")
                    && !message.contains("querysecret"),
                "error leaked secret for {sink}: {message}"
            );
        }
    }

    #[test]
    fn sink_validation_errors_redact_userinfo_query_and_fragment() {
        let store = store();
        for (sink, expected_host) in [
            (
                "http://example.com/hook?token=querysecret",
                "http://example.com/hook",
            ),
            (
                "ftp://alice:supersecret@example.com/hook?token=querysecret",
                "ftp://example.com/hook",
            ),
            (
                "https://alice:supersecret@example.com:8443/hook?token=querysecret#fragsecret",
                "https://example.com:8443/hook",
            ),
            (
                "http://alice:p@ss@bad host/hook?token=querysecret#fragsecret",
                "http://bad host/hook",
            ),
        ] {
            let err = store
                .register(&consumer("juggler", &["status"], Some(sink)))
                .unwrap_err();
            let message = err.to_string();
            assert!(
                message.contains(expected_host),
                "expected {expected_host} in {message}"
            );
            for secret in ["alice", "supersecret", "p@ss", "querysecret", "fragsecret"] {
                assert!(
                    !message.contains(secret),
                    "error leaked {secret} for {sink}: {message}"
                );
            }
        }
    }

    #[test]
    fn loopback_http_and_remote_https_sinks_are_accepted() {
        let store = store();
        for (name, sink) in [
            ("ipv4", "http://127.0.0.1:7483/hook"),
            ("ipv6", "http://[::1]:7483/hook"),
            ("localhost", "http://localhost:7483/hook"),
            ("remote", "https://example.com/hook"),
        ] {
            store
                .register(&consumer(name, &["status"], Some(sink)))
                .unwrap();
        }
    }

    #[test]
    fn unsupported_protocol_major_is_rejected() {
        let store = store();
        let mut future = consumer("juggler", &["status"], None);
        future.protocol = 2;
        assert!(store.register(&future).is_err());
    }

    #[test]
    fn requested_capabilities_filters_by_capability() {
        let store = store();
        store
            .register(&consumer(
                "juggler",
                &["status"],
                Some("http://127.0.0.1/hook"),
            ))
            .unwrap();
        let matches = store.requested_capabilities(Capability::Status).unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].name, "juggler");
    }

    #[test]
    fn remove_is_idempotent_for_a_missing_consumer() {
        let store = store();
        assert!(store.remove("never-registered").is_ok());
    }
    #[test]
    fn remove_rejects_paths_and_preserves_their_targets() {
        let root = temp_root();
        let store = ConsumerStore::open(root.clone()).unwrap();
        let unrelated = root.join("unrelated.json");
        fs::write(&unrelated, "keep me").unwrap();
        for name in [
            "../unrelated".to_string(),
            root.join("unrelated").display().to_string(),
        ] {
            assert_eq!(
                store.remove(&name).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(fs::read_to_string(&unrelated).unwrap(), "keep me");
        }
    }

    #[test]
    fn snapshot_retains_valid_consumers_and_reports_failed_records() {
        let root = temp_root();
        let store = ConsumerStore::open(root.clone()).unwrap();
        store
            .register(&consumer("valid", &["status"], None))
            .unwrap();
        fs::write(root.join("consumers/broken.json"), "{").unwrap();
        fs::write(
            root.join("consumers/unsupported.json"),
            r#"{"name":"unsupported","protocol":2,"capabilities":["status"],"sink":null}"#,
        )
        .unwrap();
        fs::create_dir(root.join("consumers/unreadable.json")).unwrap();
        let snapshot = store.snapshot().unwrap();
        assert_eq!(snapshot.registrations.len(), 1);
        assert_eq!(snapshot.registrations[0].consumer.name, "valid");
        assert_eq!(snapshot.problems.len(), 3);
        assert!(snapshot.problems.iter().any(|p| p.contains("broken.json")));
        assert!(
            snapshot
                .problems
                .iter()
                .any(|p| p.contains("unsupported.json"))
        );
        assert!(
            snapshot
                .problems
                .iter()
                .any(|p| p.contains("unreadable.json"))
        );
        assert_eq!(store.list().unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn snapshot_reports_consumer_filename_mismatch_as_problem() {
        let root = temp_root();
        let store = ConsumerStore::open(root.clone()).unwrap();
        store
            .register(&consumer("juggler", &["status"], None))
            .unwrap();
        fs::copy(
            root.join("consumers/juggler.json"),
            root.join("consumers/juggler-bak.json"),
        )
        .unwrap();

        let snapshot = store.snapshot().unwrap();
        assert_eq!(snapshot.registrations.len(), 1);
        assert_eq!(snapshot.registrations[0].consumer.name, "juggler");
        assert_eq!(snapshot.problems.len(), 1);
        assert!(
            snapshot.problems[0].contains("juggler-bak.json"),
            "{:?}",
            snapshot.problems
        );
        assert!(
            snapshot.problems[0].contains("does not match consumer name"),
            "{:?}",
            snapshot.problems
        );
        assert_eq!(store.list().unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
}
