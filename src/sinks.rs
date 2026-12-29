use crate::consumers::ConsumerRegistration;
use crate::processes::Timestamp;
use crate::protocol::{Capability, Consumer, StatusEvent};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

// Phase timeouts leave DNS resolution unbounded, which no fan-out deadline can contain.
const SINK_REQUEST_BUDGET: Duration = Duration::from_millis(600);
// A dead SSH forward accepts connections but never answers; backoff caps it at one timeout per window.
const BACKOFF_INITIAL_SECS: u64 = 10;
const BACKOFF_MAX_SECS: u64 = 60;

pub(crate) type SinkStates = BTreeMap<String, SinkState>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SinkState {
    pub sink: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_id: Option<[u8; 16]>,
    pub failures: u32,
    pub failing_since: Option<Timestamp>,
    pub retry_after: Option<Timestamp>,
    pub last_error: String,
    pub last_failure_at: Timestamp,
}

impl SinkState {
    pub(crate) fn matches(&self, registration: &ConsumerRegistration) -> bool {
        self.registration_id == registration.registration_id
            && status_sink(&registration.consumer) == Some(self.sink.as_str())
    }

    pub(crate) const fn is_failing(&self) -> bool {
        self.failures > 0
    }

    pub(crate) fn describe(&self, consumer: &str) -> String {
        let since = self
            .failing_since
            .map_or_default(|since| format!(" since {since}"));
        let retry = self
            .retry_after
            .map_or_default(|retry| format!(", next attempt after {retry}"));
        let attempts = if self.failures == 1 {
            "attempt"
        } else {
            "attempts"
        };
        format!(
            "{consumer} unreachable{since} ({} failed {attempts}{retry}): {}",
            self.failures,
            sanitize_sink_error(&self.sink, &self.last_error)
        )
    }
}

pub(crate) fn sink_backing_off(state: Option<&SinkState>, sink: &str, now: Timestamp) -> bool {
    state.is_some_and(|state| {
        state.is_failing()
            && state.sink == sink
            && state
                .retry_after
                .is_some_and(|retry_after| now < retry_after)
    })
}

pub(crate) fn next_sink_state(
    previous: Option<&SinkState>,
    registration: &ConsumerRegistration,
    result: Result<(), &str>,
    now: Timestamp,
) -> Option<SinkState> {
    let sink = status_sink(&registration.consumer)?;
    let previous = previous.filter(|state| state.matches(registration));
    match result {
        Ok(()) => previous.map(|state| SinkState {
            failures: 0,
            failing_since: None,
            retry_after: None,
            ..state.clone()
        }),
        Err(error) => {
            let continuing = previous.filter(|state| state.is_failing());
            let failures = continuing.map_or(1, |state| state.failures.saturating_add(1));
            let now = continuing.map_or(now, |state| now.max(state.last_failure_at));
            Some(SinkState {
                sink: sink.to_string(),
                registration_id: registration.registration_id,
                failures,
                failing_since: Some(
                    continuing
                        .and_then(|state| state.failing_since)
                        .unwrap_or(now),
                ),
                retry_after: Some(now.after_seconds(backoff_seconds(failures))),
                last_error: sanitize_sink_error(sink, error),
                last_failure_at: now,
            })
        }
    }
}

// Pushing a due retry forward before trying it leaves concurrent hooks backing off, so only the
// hook that claimed it pays the timeout.
pub(crate) fn claim_due_retries(
    states: &SinkStates,
    registrations: &[ConsumerRegistration],
    now: Timestamp,
) -> SinkStates {
    states
        .iter()
        .map(|(name, state)| {
            let due = state.is_failing()
                && !sink_backing_off(Some(state), &state.sink, now)
                && registrations.iter().any(|registration| {
                    &registration.consumer.name == name && state.matches(registration)
                });
            let state = if due {
                SinkState {
                    retry_after: Some(now.after_seconds(backoff_seconds(state.failures))),
                    ..state.clone()
                }
            } else {
                state.clone()
            };
            (name.clone(), state)
        })
        .collect()
}

fn backoff_seconds(failures: u32) -> u64 {
    let doublings = failures.saturating_sub(1).min(16);
    (BACKOFF_INITIAL_SECS << doublings).min(BACKOFF_MAX_SECS)
}

pub(crate) trait HttpClient {
    fn post_json(&self, url: &str, body: &[u8], timeout: Duration) -> Result<u16, String>;
}

impl<T: HttpClient + ?Sized> HttpClient for &T {
    fn post_json(&self, url: &str, body: &[u8], timeout: Duration) -> Result<u16, String> {
        (**self).post_json(url, body, timeout)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SinkProblem {
    pub consumer: String,
    pub message: String,
}

pub(crate) struct FanoutOutcome {
    pub problems: Vec<SinkProblem>,
    pub delivered: Vec<String>,
    pub undelivered: usize,
}

pub(crate) struct SinkFanout<C: HttpClient> {
    client: C,
}

impl<C: HttpClient> SinkFanout<C> {
    pub(crate) const fn new(client: C) -> Self {
        Self { client }
    }

    #[cfg(test)]
    pub(crate) fn send(&self, event: &StatusEvent, consumers: &[Consumer]) -> Vec<SinkProblem> {
        self.send_until(event, consumers, None).problems
    }

    pub(crate) fn send_until(
        &self,
        event: &StatusEvent,
        consumers: &[Consumer],
        deadline: Option<Instant>,
    ) -> FanoutOutcome {
        let mut outcome = FanoutOutcome {
            problems: Vec::new(),
            delivered: Vec::new(),
            undelivered: 0,
        };
        let body = match serde_json::to_vec(event) {
            Ok(bytes) => bytes,
            Err(e) => {
                outcome.problems.push(SinkProblem {
                    consumer: "*".to_string(),
                    message: format!("failed to encode status event: {e}"),
                });
                return outcome;
            }
        };
        for (index, consumer) in consumers.iter().enumerate() {
            let Some(sink) = status_sink(consumer) else {
                continue;
            };
            let timeout = deadline.map_or(SINK_REQUEST_BUDGET, |deadline| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(SINK_REQUEST_BUDGET)
            });
            if timeout.is_zero() {
                outcome.undelivered += consumers[index..].iter().filter_map(status_sink).count();
                break;
            }
            match self.client.post_json(sink, &body, timeout) {
                Ok(status) if (200..300).contains(&status) => {
                    outcome.delivered.push(consumer.name.clone());
                }
                Ok(status) => outcome.problems.push(SinkProblem {
                    consumer: consumer.name.clone(),
                    message: format!("sink responded with status {status}"),
                }),
                Err(message) => outcome.problems.push(SinkProblem {
                    consumer: consumer.name.clone(),
                    message: sanitize_sink_error(sink, &message),
                }),
            }
        }
        outcome
    }
}

pub(crate) fn status_sink(consumer: &Consumer) -> Option<&str> {
    consumer
        .capabilities
        .contains(&Capability::Status)
        .then_some(consumer.sink.as_deref())
        .flatten()
}

pub(crate) struct UreqHttpClient {
    agent: ureq::Agent,
}

impl UreqHttpClient {
    pub(crate) fn new() -> Self {
        // ureq defaults read HTTP(S)_PROXY/ALL_PROXY from the hook's inherited environment and
        // follow redirects; both would send events somewhere no consumer registered.
        let config = ureq::Agent::config_builder()
            .proxy(None)
            .max_redirects(0)
            .timeout_global(Some(SINK_REQUEST_BUDGET))
            .timeout_connect(Some(Duration::from_millis(200)))
            .timeout_recv_response(Some(Duration::from_millis(200)))
            .timeout_recv_body(Some(Duration::from_millis(200)))
            .build();
        Self {
            agent: config.into(),
        }
    }
}

impl Default for UreqHttpClient {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpClient for UreqHttpClient {
    fn post_json(&self, url: &str, body: &[u8], timeout: Duration) -> Result<u16, String> {
        match self
            .agent
            .post(url)
            .header("Content-Type", "application/json")
            .config()
            .timeout_global(Some(timeout))
            .build()
            .send(body)
        {
            Ok(response) => Ok(response.status().as_u16()),
            Err(ureq::Error::StatusCode(code)) => Ok(code),
            Err(e) => Err(sanitize_sink_error(url, &e.to_string())),
        }
    }
}

fn sanitize_sink_error(sink: &str, message: &str) -> String {
    let redacted = crate::consumers::redact_sink_url(sink);
    let mut sanitized = if !sink.is_empty() && redacted != sink {
        let mut text = message.replace(sink, &redacted);
        if let Some((before_fragment, _)) = sink.split_once('#')
            && !before_fragment.is_empty()
            && before_fragment != redacted
        {
            text = text.replace(before_fragment, &redacted);
        }
        text
    } else {
        message.to_string()
    };

    sanitized = redact_embedded_urls(&sanitized);

    if let Some((before_fragment, fragment)) = sink.split_once('#') {
        if !fragment.is_empty() {
            sanitized = sanitized.replace(&format!("#{fragment}"), "");
        }
        if let Some((_, query)) = before_fragment.split_once('?')
            && !query.is_empty()
        {
            sanitized = sanitized.replace(&format!("?{query}"), "");
        }
    } else if let Some((_, query)) = sink.split_once('?')
        && !query.is_empty()
    {
        sanitized = sanitized.replace(&format!("?{query}"), "");
    }

    if let Some((_, rest)) = sink.split_once("://") {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
        if let Some((userinfo, _)) = authority.rsplit_once('@')
            && !userinfo.is_empty()
        {
            sanitized = sanitized.replace(&format!("{userinfo}@"), "");
        }
    }

    sanitized
}

fn redact_embedded_urls(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut remaining = text;
    while let Some(pos) = find_url_start(remaining) {
        result.push_str(&remaining[..pos]);
        let candidate = &remaining[pos..];
        let end = candidate
            .find(|c: char| {
                c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | '>' | ',' | ';')
            })
            .unwrap_or(candidate.len());
        let raw_url = &candidate[..end];
        let trimmed = raw_url.trim_end_matches([':', '.']);
        let trailing = &raw_url[trimmed.len()..];
        result.push_str(&crate::consumers::redact_sink_url(trimmed));
        result.push_str(trailing);
        remaining = &candidate[end..];
    }
    result.push_str(remaining);
    result
}

fn find_url_start(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    for i in 0..bytes.len() {
        let rest = &bytes[i..];
        if rest
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"http://"))
            || rest
                .get(..8)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"https://"))
        {
            return Some(i);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Activity, Agent, PROTOCOL_VERSION, Phase, SessionIdentity};
    use std::cell::RefCell;
    use std::thread;

    fn event() -> StatusEvent {
        StatusEvent {
            protocol: PROTOCOL_VERSION,
            binding_id: "binding-1".into(),
            agent: Agent::Claude,
            event: "PreToolUse".into(),
            phase: Phase::Working,
            running: true,
            observed_at: "2026-09-04T00:00:00Z".into(),
            last_prompt_at: None,
            awaiting_user: false,
            revision: None,
            session: SessionIdentity {
                id: "s".into(),
                cwd: "/tmp".into(),
                transcript_path: None,
                title: None,
                model: None,
                effort: None,
                permission_mode: None,
            },
            process: None,
            terminal: None,
            tmux: None,
            git: None,
            remote_host: None,
            activity: Activity::default(),
        }
    }

    fn consumer(name: &str, capabilities: &[&str], sink: Option<&str>) -> Consumer {
        Consumer {
            name: name.to_string(),
            protocol: PROTOCOL_VERSION,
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

    struct StubClient {
        response: Result<u16, String>,
        calls: RefCell<Vec<String>>,
    }

    impl StubClient {
        fn ok() -> Self {
            Self {
                response: Ok(200),
                calls: RefCell::new(Vec::new()),
            }
        }

        fn failing(message: &str) -> Self {
            Self {
                response: Err(message.to_string()),
                calls: RefCell::new(Vec::new()),
            }
        }

        fn non_2xx(status: u16) -> Self {
            Self {
                response: Ok(status),
                calls: RefCell::new(Vec::new()),
            }
        }
    }

    impl HttpClient for StubClient {
        fn post_json(
            &self,
            url: &str,
            _body: &[u8],
            _: std::time::Duration,
        ) -> Result<u16, String> {
            self.calls.borrow_mut().push(url.to_string());
            self.response.clone()
        }
    }

    fn at(seconds: u64) -> Timestamp {
        Timestamp::parse("2026-12-11T00:00:00Z")
            .unwrap()
            .after_seconds(seconds)
    }

    fn registration(name: &str, sink: &str) -> ConsumerRegistration {
        ConsumerRegistration {
            consumer: consumer(name, &["status"], Some(sink)),
            registration_id: None,
        }
    }

    fn failed_times(count: u32) -> SinkState {
        let registration = registration("juggler", "http://sink");
        (0..count)
            .fold(None, |state: Option<SinkState>, attempt| {
                next_sink_state(
                    state.as_ref(),
                    &registration,
                    Err("timeout: receive response"),
                    at(u64::from(attempt) * 100),
                )
            })
            .unwrap()
    }

    #[test]
    fn repeated_failures_double_the_backoff_up_to_a_minute() {
        let waits: Vec<u64> = (1..=5)
            .map(|count| {
                let state = failed_times(count);
                state
                    .retry_after
                    .unwrap()
                    .seconds_since(state.last_failure_at)
            })
            .collect();
        assert_eq!(waits, [10, 20, 40, 60, 60]);
        let state = failed_times(3);
        assert_eq!(state.failing_since, Some(at(0)));
        assert_eq!(state.failures, 3);
    }

    #[test]
    fn a_success_marks_a_failing_sink_reachable_and_keeps_its_last_error() {
        let failing = failed_times(2);
        let registration = registration("juggler", "http://sink");
        let recovered = next_sink_state(Some(&failing), &registration, Ok(()), at(500)).unwrap();
        assert_eq!(
            recovered,
            SinkState {
                failures: 0,
                failing_since: None,
                retry_after: None,
                ..failing
            }
        );
        assert_eq!(
            next_sink_state(None, &registration, Ok(()), at(500)),
            None,
            "a sink that never failed needs no state"
        );
    }

    #[test]
    fn a_reregistered_sink_starts_with_a_fresh_backoff() {
        let failing = failed_times(4);
        for registration in [
            registration("juggler", "http://other"),
            ConsumerRegistration {
                registration_id: Some([1; 16]),
                ..registration("juggler", "http://sink")
            },
        ] {
            let state =
                next_sink_state(Some(&failing), &registration, Err("refused"), at(900)).unwrap();
            assert_eq!(state.failures, 1);
            assert_eq!(state.failing_since, Some(at(900)));
            assert_eq!(
                next_sink_state(Some(&failing), &registration, Ok(()), at(900)),
                None
            );
        }
    }

    #[test]
    fn a_sink_backs_off_only_until_retry_after_and_only_while_failing() {
        let state = failed_times(1);
        let recovered = SinkState {
            failures: 0,
            ..state.clone()
        };
        assert_eq!(
            [
                sink_backing_off(Some(&state), "http://sink", at(9)),
                sink_backing_off(Some(&state), "http://sink", at(10)),
                sink_backing_off(Some(&state), "http://other", at(9)),
                sink_backing_off(Some(&recovered), "http://sink", at(9)),
            ],
            [true, false, false, false]
        );
    }

    #[test]
    fn only_a_due_retry_of_a_registered_sink_is_claimed() {
        let failing = failed_times(2);
        let now = failing.retry_after.unwrap();
        let waiting = SinkState {
            retry_after: Some(now.after_seconds(5)),
            ..failing.clone()
        };
        let states = SinkStates::from([
            ("due".to_string(), failing.clone()),
            ("moved".to_string(), failing),
            ("waiting".to_string(), waiting),
        ]);
        let registrations = [
            registration("due", "http://sink"),
            registration("moved", "http://other"),
            registration("waiting", "http://sink"),
        ];

        let claimed = claim_due_retries(&states, &registrations, now);

        assert_eq!(
            claimed["due"].retry_after,
            Some(now.after_seconds(20)),
            "the claim holds the retry for one backoff window"
        );
        assert_eq!(claimed["moved"], states["moved"]);
        assert_eq!(claimed["waiting"], states["waiting"]);
    }

    #[test]
    fn a_failing_sink_describes_its_outage() {
        assert_eq!(
            failed_times(1).describe("juggler"),
            "juggler unreachable since 2026-12-11T00:00:00Z (1 failed attempt, next attempt after 2026-12-11T00:00:10Z): timeout: receive response"
        );
        assert!(
            failed_times(3)
                .describe("juggler")
                .contains("(3 failed attempts,")
        );
    }

    #[test]
    fn consumers_without_a_sink_are_skipped() {
        let client = StubClient::ok();
        let consumers = vec![consumer("ringleader", &["status"], None)];
        let problems = SinkFanout::new(&client).send(&event(), &consumers);
        assert!(problems.is_empty());
        assert!(client.calls.borrow().is_empty());
    }

    #[test]
    fn a_non_2xx_response_becomes_a_sink_problem() {
        let client = StubClient::non_2xx(500);
        let consumers = vec![consumer("juggler", &["status"], Some("http://sink"))];
        let problems = SinkFanout::new(&client).send(&event(), &consumers);
        assert_eq!(problems.len(), 1);
        assert_eq!(problems[0].consumer, "juggler");
        assert!(problems[0].message.contains("500"));
    }

    #[test]
    fn a_transport_failure_becomes_a_sink_problem() {
        let client = StubClient::failing("connection refused");
        let consumers = vec![consumer("juggler", &["status"], Some("http://sink"))];
        let problems = SinkFanout::new(&client).send(&event(), &consumers);
        assert_eq!(problems.len(), 1);
        assert!(problems[0].message.contains("connection refused"));
    }

    #[test]
    fn sink_error_messages_redact_userinfo_query_and_fragment() {
        let sink = "http://alice:supersecret@127.0.0.1:7483/hook?token=querysecret#fragsecret";
        let client = StubClient::failing(&format!("failed to post to {sink}: connection refused"));
        let consumers = vec![consumer("juggler", &["status"], Some(sink))];
        let problems = SinkFanout::new(&client).send(&event(), &consumers);
        assert_eq!(problems.len(), 1);
        assert_eq!(
            problems[0].message,
            "failed to post to http://127.0.0.1:7483/hook: connection refused"
        );

        let err = UreqHttpClient::new()
            .post_json(
                "http://alice:supersecret@bad host/hook?token=querysecret#fragsecret",
                b"{}",
                Duration::from_millis(100),
            )
            .unwrap_err();
        for secret in ["alice", "supersecret", "querysecret", "fragsecret"] {
            assert!(!err.contains(secret), "ureq error leaked {secret}: {err}");
        }

        let state = next_sink_state(
            None,
            &registration("juggler", sink),
            Err("request failed for https://bob:pw@example.com/x?api_key=leak#top: timeout"),
            at(0),
        )
        .unwrap();
        assert_eq!(
            state.last_error,
            "request failed for https://example.com/x: timeout"
        );
        assert!(state.describe("juggler").contains("https://example.com/x"));
        assert!(!state.describe("juggler").contains("leak"));
    }

    #[test]
    fn a_request_uses_the_remaining_fanout_deadline() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        let consumers = [
            consumer("one", &["status"], Some(&url)),
            consumer("two", &["status"], Some(&url)),
        ];
        let outcome = SinkFanout::new(UreqHttpClient::new()).send_until(
            &event(),
            &consumers,
            Some(Instant::now() + Duration::from_millis(100)),
        );
        assert_eq!(outcome.problems.len(), 1);
        assert_eq!(outcome.problems[0].consumer, "one");
        assert!(
            outcome.problems[0].message.contains("global"),
            "{:?}",
            outcome.problems
        );
        assert_eq!(outcome.undelivered, 1);
    }

    #[test]
    fn a_deadline_skips_remaining_sink_deliveries() {
        struct SlowClient {
            calls: RefCell<usize>,
        }

        impl HttpClient for SlowClient {
            fn post_json(
                &self,
                _url: &str,
                _body: &[u8],
                _: std::time::Duration,
            ) -> Result<u16, String> {
                *self.calls.borrow_mut() += 1;
                thread::sleep(Duration::from_millis(30));
                Ok(200)
            }
        }

        let client = SlowClient {
            calls: RefCell::new(0),
        };
        let consumers = vec![
            consumer("one", &["status"], Some("http://one")),
            consumer("two", &["status"], Some("http://two")),
            consumer("three", &["status"], Some("http://three")),
        ];
        let outcome = SinkFanout::new(&client).send_until(
            &event(),
            &consumers,
            Some(Instant::now() + Duration::from_millis(10)),
        );
        assert_eq!(*client.calls.borrow(), 1);
        assert_eq!(outcome.undelivered, 2);
        assert!(outcome.problems.is_empty());
    }
}
