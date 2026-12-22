//! Official Rust SDK for Obziv observability (Axum, Actix-web, Rocket, Warp, Tower, stdlib HTTP).

use std::cell::RefCell;
use std::collections::HashMap;
use std::env;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const VERSION: &str = "0.1.0";
pub const DEFAULT_INGEST_URL: &str = "https://ingest.obziv.com";

const MAX_BUFFERED_SPANS: usize = 5000;
const BATCH_FLUSH_THRESHOLD: usize = 50;

const DEFAULT_IGNORE_PATHS: &[&str] = &[
    "/health",
    "/health/",
    "/healthz",
    "/healthz/",
    "/ready",
    "/ready/",
    "/livez",
    "/livez/",
    "/metrics",
    "/metrics/",
];

const SENSITIVE_KEYS: &[&str] = &[
    "authorization",
    "api_key",
    "apikey",
    "token",
    "secret",
    "password",
    "passwd",
    "pwd",
    "x-api-key",
    "cookie",
    "set-cookie",
    "credit_card",
    "card_number",
    "cvv",
    "ssn",
    "private_key",
    "jwt",
    "session",
    "bearer",
    "pin",
];

static COUNTER: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static ACTIVE_TRACE: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
}

#[derive(Clone, Debug)]
pub struct Config {
    pub api_key: String,
    pub ingest_url: String,
    pub service_name: String,
    pub environment: String,
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            api_key: env::var("OBZIV_API_KEY").unwrap_or_default().trim().to_string(),
            ingest_url: env::var("OBZIV_INGEST_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_INGEST_URL.to_string()),
            service_name: env::var("OBZIV_SERVICE_NAME")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "rust-service".to_string()),
            environment: env::var("OBZIV_ENVIRONMENT")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "production".to_string()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Span {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub kind: String,
    pub start_time_epoch_us: u128,
    pub end_time_epoch_us: u128,
    pub duration_ms: f64,
    pub status_code: String,
    pub error_message: Option<String>,
    pub file_path: Option<String>,
    pub line_number: Option<u32>,
    pub attributes: HashMap<String, String>,
    pub input_payload: Option<String>,
    pub output_payload: Option<String>,
}

type TransportFn = Arc<dyn Fn(&str, &str) + Send + Sync>;

#[derive(Clone)]
pub struct Client {
    pub config: Config,
    buffer: Arc<Mutex<HashMap<String, Vec<Span>>>>,
    buffered_count: Arc<AtomicUsize>,
    transport: Arc<Mutex<Option<TransportFn>>>,
    agent: ureq::Agent,
    last_ingest_err_sec: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
}

impl Client {
    pub fn new(config: Config) -> Self {
        Self::new_with_options(config, false)
    }

    pub fn init(config: Config) -> Self {
        Self::new_with_options(config, true)
    }

    pub fn new_with_options(mut config: Config, background_flush: bool) -> Self {
        config.api_key = config.api_key.trim().to_string();
        if config.ingest_url.trim().is_empty() {
            config.ingest_url = DEFAULT_INGEST_URL.to_string();
        }
        config.ingest_url = config.ingest_url.trim_end_matches('/').to_string();
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(3))
            .timeout(Duration::from_secs(4))
            .build();
        let client = Self {
            config,
            buffer: Arc::new(Mutex::new(HashMap::new())),
            buffered_count: Arc::new(AtomicUsize::new(0)),
            transport: Arc::new(Mutex::new(None)),
            agent,
            last_ingest_err_sec: Arc::new(AtomicU64::new(0)),
            closed: Arc::new(AtomicBool::new(false)),
        };
        if background_flush && !client.config.api_key.is_empty() {
            let bg = client.clone();
            let _ = thread::Builder::new()
                .name("obziv-flusher".to_string())
                .spawn(move || {
                    while !bg.closed.load(Ordering::Relaxed) {
                        thread::sleep(Duration::from_millis(1500));
                        bg.flush();
                    }
                });
        }
        client
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
        self.flush();
    }

    pub fn set_transport<F>(&self, f: F)
    where
        F: Fn(&str, &str) + Send + Sync + 'static,
    {
        if let Ok(mut guard) = self.transport.lock() {
            *guard = Some(Arc::new(f));
        }
    }

    pub fn active_trace() -> Option<(String, String)> {
        ACTIVE_TRACE.with(|cell| cell.borrow().clone())
    }

    pub fn record_span(&self, span: Span) {
        if self.config.api_key.is_empty() {
            return;
        }
        if self.buffered_count.load(Ordering::Relaxed) >= MAX_BUFFERED_SPANS {
            return;
        }
        if let Ok(mut buf) = self.buffer.lock() {
            buf.entry(span.trace_id.clone()).or_default().push(span);
            let n = self.buffered_count.fetch_add(1, Ordering::Relaxed) + 1;
            drop(buf);
            if n >= BATCH_FLUSH_THRESHOLD {
                self.flush();
            }
        }
    }

    #[track_caller]
    pub fn trace_span<T, F>(
        &self,
        name: &str,
        kind: &str,
        attributes: HashMap<String, String>,
        f: F,
    ) -> Result<T, String>
    where
        F: FnOnce() -> Result<T, String>,
    {
        let loc = std::panic::Location::caller();
        let prev = Self::active_trace();
        let (trace_id, parent_id) = match &prev {
            Some((t, p)) => (t.clone(), Some(p.clone())),
            None => (gen_id("trc_rs"), None),
        };
        let span_id = gen_id("spn");
        ACTIVE_TRACE.with(|cell| cell.replace(Some((trace_id.clone(), span_id.clone()))));
        let start_us = now_epoch_us();
        let start_inst = Instant::now();
        let res = f();
        let end_us = now_epoch_us();
        let dur_ms = (start_inst.elapsed().as_micros() as f64) / 1000.0;
        ACTIVE_TRACE.with(|cell| cell.replace(prev));

        self.record_span(Span {
            trace_id,
            span_id,
            parent_span_id: parent_id,
            name: name.to_string(),
            kind: kind.to_string(),
            start_time_epoch_us: start_us,
            end_time_epoch_us: end_us,
            duration_ms: (dur_ms * 100.0).round() / 100.0,
            status_code: if res.is_err() { "ERROR" } else { "OK" }.to_string(),
            error_message: res.as_ref().err().cloned(),
            file_path: Some(loc.file().replace('\\', "/")),
            line_number: Some(loc.line()),
            attributes,
            input_payload: None,
            output_payload: None,
        });
        res
    }

    #[track_caller]
    pub fn observe_job<T, F>(
        &self,
        name: &str,
        mut attributes: HashMap<String, String>,
        f: F,
    ) -> Result<T, String>
    where
        F: FnOnce() -> Result<T, String>,
    {
        let loc = std::panic::Location::caller();
        let span_name = if name.starts_with("JOB ") || name.starts_with("CRON ") {
            name.to_string()
        } else {
            format!("JOB {}", name)
        };
        let prev = Self::active_trace();
        let trace_id = gen_id("trc_job");
        let span_id = gen_id("spn_job");
        ACTIVE_TRACE.with(|cell| cell.replace(Some((trace_id.clone(), span_id.clone()))));
        let start_us = now_epoch_us();
        let start_inst = Instant::now();
        let res = f();
        let end_us = now_epoch_us();
        let dur_ms = (start_inst.elapsed().as_micros() as f64) / 1000.0;
        ACTIVE_TRACE.with(|cell| cell.replace(prev));

        attributes
            .entry("process.component".to_string())
            .or_insert_with(|| "worker".to_string());

        self.record_span(Span {
            trace_id,
            span_id,
            parent_span_id: None,
            name: span_name,
            kind: "worker".to_string(),
            start_time_epoch_us: start_us,
            end_time_epoch_us: end_us,
            duration_ms: (dur_ms * 100.0).round() / 100.0,
            status_code: if res.is_err() { "ERROR" } else { "OK" }.to_string(),
            error_message: res.as_ref().err().cloned(),
            file_path: Some(loc.file().replace('\\', "/")),
            line_number: Some(loc.line()),
            attributes,
            input_payload: None,
            output_payload: None,
        });
        res
    }

    #[track_caller]
    pub fn trace_external<T, F>(&self, method: &str, url: &str, f: F) -> Result<T, String>
    where
        F: FnOnce() -> Result<T, String>,
    {
        let clean = sanitize_url(url);
        let upper = method.to_ascii_uppercase();
        let (host, path) = split_url_host_path(&clean);
        let span_name = if host.is_empty() {
            format!("{} {}", upper, path)
        } else {
            format!("{} {}{}", upper, host, path)
        };
        let mut attrs = HashMap::new();
        attrs.insert("http.method".to_string(), upper);
        attrs.insert("http.url".to_string(), clean);
        attrs.insert("http.host".to_string(), host);
        attrs.insert("http.path".to_string(), path);
        attrs.insert("process.component".to_string(), "external".to_string());
        self.trace_span(&span_name, "external", attrs, f)
    }

    #[track_caller]
    pub fn capture_exception(&self, err_type: &str, message: &str, mut attributes: HashMap<String, String>) {
        let loc = std::panic::Location::caller();
        let now_us = now_epoch_us();
        let (trace_id, parent_id) = match Self::active_trace() {
            Some((t, p)) => (t, Some(p)),
            None => (gen_id("trc_err"), None),
        };
        attributes.insert("error.type".to_string(), err_type.to_string());
        self.record_span(Span {
            trace_id,
            span_id: gen_id("spn_err"),
            parent_span_id: parent_id,
            name: format!("exception: {}", err_type),
            kind: "internal".to_string(),
            start_time_epoch_us: now_us,
            end_time_epoch_us: now_us,
            duration_ms: 0.0,
            status_code: "ERROR".to_string(),
            error_message: Some(format!("{}: {}", err_type, message)),
            file_path: Some(loc.file().replace('\\', "/")),
            line_number: Some(loc.line()),
            attributes,
            input_payload: None,
            output_payload: None,
        });
    }

    pub fn trace_http_request<F>(
        &self,
        method: &str,
        path: &str,
        headers: &HashMap<String, String>,
        remote_addr: Option<&str>,
        handler: F,
    ) -> Result<u16, String>
    where
        F: FnOnce() -> Result<u16, String>,
    {
        self.trace_http_request_with_payloads(method, path, headers, remote_addr, None, || {
            handler().map(|code| (code, None))
        })
    }

    pub fn trace_http_request_with_payloads<F>(
        &self,
        method: &str,
        path: &str,
        headers: &HashMap<String, String>,
        remote_addr: Option<&str>,
        request_payload: Option<&str>,
        handler: F,
    ) -> Result<u16, String>
    where
        F: FnOnce() -> Result<(u16, Option<String>), String>,
    {
        let mut parts = path.splitn(2, '?');
        let path_only = parts.next().unwrap_or("/");
        let raw_query = parts.next().unwrap_or("");
        if path_only.starts_with("/static/") || DEFAULT_IGNORE_PATHS.contains(&path_only) {
            return handler().map(|(code, _)| code);
        }

        let lower: HashMap<String, String> = headers
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
            .collect();

        let trace_id = lower
            .get("x-trace-id")
            .or_else(|| lower.get("x-request-id"))
            .cloned()
            .unwrap_or_else(|| gen_id("trc_rs"));
        let span_id = gen_id("spn_root");

        let prev = ACTIVE_TRACE.with(|cell| cell.replace(Some((trace_id.clone(), span_id.clone()))));
        let start_us = now_epoch_us();
        let start_inst = Instant::now();
        let res = handler();
        let end_us = now_epoch_us();
        let dur_ms = (start_inst.elapsed().as_micros() as f64) / 1000.0;
        ACTIVE_TRACE.with(|cell| cell.replace(prev));

        let (status, mut err_msg, resp_payload) = match &res {
            Ok((code, body)) => (*code, None, body.clone()),
            Err(e) => (500u16, Some(e.clone()), None),
        };
        if err_msg.is_none() && status >= 500 {
            err_msg = resp_payload
                .as_deref()
                .and_then(extract_json_error)
                .or_else(|| Some(format!("HTTP {} on {} {}", status, method.to_ascii_uppercase(), path_only)));
        }

        let mut attrs = HashMap::new();
        attrs.insert("http.method".to_string(), method.to_ascii_uppercase());
        attrs.insert("http.path".to_string(), path_only.to_string());
        attrs.insert("http.route".to_string(), path_only.to_string());
        attrs.insert("http.status_code".to_string(), status.to_string());
        attrs.insert("http.client_ip".to_string(), extract_client_ip(&lower, remote_addr));
        if let Some(ua) = lower.get("user-agent") {
            attrs.insert("http.user_agent".to_string(), ua.clone());
        }
        if let Some(referer) = lower.get("referer") {
            let clean_ref = sanitize_url(referer);
            if !clean_ref.is_empty() {
                attrs.insert("http.referer".to_string(), clean_ref);
            }
        }
        let safe_qs = sanitize_query_string(raw_query);
        if !safe_qs.is_empty() {
            attrs.insert("http.query_string".to_string(), safe_qs);
        }
        attrs.insert("process.component".to_string(), "api".to_string());

        self.record_span(Span {
            trace_id,
            span_id,
            parent_span_id: None,
            name: format!("{} {}", method.to_ascii_uppercase(), path_only),
            kind: "http".to_string(),
            start_time_epoch_us: start_us,
            end_time_epoch_us: end_us,
            duration_ms: (dur_ms * 100.0).round() / 100.0,
            status_code: if err_msg.is_some() || status >= 500 {
                "ERROR".to_string()
            } else {
                "OK".to_string()
            },
            error_message: err_msg,
            file_path: None,
            line_number: None,
            attributes: attrs,
            input_payload: request_payload.and_then(sanitize_payload_str),
            output_payload: resp_payload.as_deref().and_then(sanitize_payload_str),
        });

        res.map(|(code, _)| code)
    }

    #[track_caller]
    pub fn trace_db<T, F>(&self, db_system: &str, sql: &str, f: F) -> Result<T, String>
    where
        F: FnOnce() -> Result<T, String>,
    {
        let loc = std::panic::Location::caller();
        let start_us = now_epoch_us();
        let start_inst = Instant::now();
        let res = f();
        let end_us = now_epoch_us();
        let dur_ms = (start_inst.elapsed().as_micros() as f64) / 1000.0;

        let active = Self::active_trace();
        if active.is_none() && res.is_ok() {
            return res;
        }
        let (trace_id, parent_id) = match active {
            Some((t, p)) => (t, Some(p)),
            None => (gen_id("trc_db"), None),
        };
        let op = sql
            .split_whitespace()
            .next()
            .unwrap_or("QUERY")
            .to_ascii_uppercase();

        let mut attrs = HashMap::new();
        attrs.insert("db.system".to_string(), db_system.to_string());
        attrs.insert("db.operation".to_string(), op.clone());
        attrs.insert("db.statement".to_string(), sql.chars().take(500).collect());
        attrs.insert("process.component".to_string(), "db".to_string());

        self.record_span(Span {
            trace_id,
            span_id: gen_id("spn_db"),
            parent_span_id: parent_id,
            name: op,
            kind: "db".to_string(),
            start_time_epoch_us: start_us,
            end_time_epoch_us: end_us,
            duration_ms: (dur_ms * 100.0).round() / 100.0,
            status_code: if res.is_err() { "ERROR" } else { "OK" }.to_string(),
            error_message: res.as_ref().err().cloned(),
            file_path: Some(loc.file().replace('\\', "/")),
            line_number: Some(loc.line()),
            attributes: attrs,
            input_payload: None,
            output_payload: None,
        });
        res
    }

    pub fn record_metric(
        &self,
        name: &str,
        value: f64,
        unit: &str,
        metric_type: &str,
        attributes: HashMap<String, String>,
    ) {
        if self.config.api_key.is_empty() {
            return;
        }
        let ts = epoch_us_to_rfc3339(now_epoch_us());
        let attrs: Vec<String> = attributes
            .iter()
            .map(|(k, v)| format!("\"{}\":\"{}\"", json_escape(k), json_escape(v)))
            .collect();
        let body = format!(
            "{{\"service_name\":\"{}\",\"environment\":\"{}\",\"metrics\":[{{\"name\":\"{}\",\"value\":{},\"unit\":\"{}\",\"type\":\"{}\",\"timestamp\":\"{}\",\"attributes\":{{{}}}}}]}}",
            json_escape(&self.config.service_name),
            json_escape(&self.config.environment),
            json_escape(name),
            value,
            json_escape(unit),
            json_escape(if metric_type.is_empty() { "gauge" } else { metric_type }),
            ts,
            attrs.join(",")
        );
        self.post_json("/api/v1/telemetry/metrics", &body);
    }

    pub fn record_log(&self, level: &str, message: &str, attributes: HashMap<String, String>) {
        if self.config.api_key.is_empty() {
            return;
        }
        let ts = epoch_us_to_rfc3339(now_epoch_us());
        let (tid_json, sid_json) = match Self::active_trace() {
            Some((t, s)) => (
                format!("\"{}\"", json_escape(&t)),
                format!("\"{}\"", json_escape(&s)),
            ),
            None => ("null".to_string(), "null".to_string()),
        };
        let attrs: Vec<String> = attributes
            .iter()
            .map(|(k, v)| format!("\"{}\":\"{}\"", json_escape(k), json_escape(v)))
            .collect();
        let body = format!(
            "{{\"service_name\":\"{}\",\"environment\":\"{}\",\"logs\":[{{\"level\":\"{}\",\"message\":\"{}\",\"timestamp\":\"{}\",\"trace_id\":{},\"span_id\":{},\"attributes\":{{{}}}}}]}}",
            json_escape(&self.config.service_name),
            json_escape(&self.config.environment),
            json_escape(&level.to_ascii_uppercase()),
            json_escape(message),
            ts,
            tid_json,
            sid_json,
            attrs.join(",")
        );
        self.post_json("/api/v1/telemetry/logs", &body);
    }

    pub fn flush(&self) -> usize {
        let batches = {
            let mut guard = match self.buffer.lock() {
                Ok(g) => g,
                Err(_) => return 0,
            };
            self.buffered_count.store(0, Ordering::Relaxed);
            std::mem::take(&mut *guard)
        };
        let mut count = 0;
        for (tid, spans) in batches {
            if spans.is_empty() {
                continue;
            }
            count += spans.len();
            let payload = serialize_batch(&tid, &self.config, &spans);
            self.post_json("/api/v1/telemetry/ingest", &payload);
        }
        count
    }

    fn post_json(&self, path: &str, body: &str) {
        if let Some(tx) = self.transport.lock().ok().and_then(|g| g.clone()) {
            tx(path, body);
            return;
        }
        if self.config.api_key.is_empty() {
            return;
        }
        let url = format!("{}{}", self.config.ingest_url, path);
        let resp = self
            .agent
            .post(&url)
            .set("Content-Type", "application/json")
            .set("X-API-Key", &self.config.api_key)
            .set("User-Agent", &format!("obziv-sdk-rust/{}", VERSION))
            .send_string(body);
        if let Err(ureq::Error::Status(code, response)) = resp {
            if code >= 400 {
                let now_sec = (now_epoch_us() / 1_000_000) as u64;
                let prev = self.last_ingest_err_sec.load(Ordering::Relaxed);
                if now_sec.saturating_sub(prev) >= 60
                    && self
                        .last_ingest_err_sec
                        .compare_exchange(prev, now_sec, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                {
                    let raw = response.into_string().unwrap_or_default();
                    let detail = extract_json_error(&raw).unwrap_or_else(|| raw.trim().to_string());
                    let clipped: String = detail.chars().take(320).collect();
                    eprintln!(
                        "[Obziv] Telemetry rejected (HTTP {}): {}",
                        code,
                        if clipped.is_empty() {
                            format!("HTTP {}", code)
                        } else {
                            clipped
                        }
                    );
                }
            }
        }
    }
}

fn now_epoch_us() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros())
        .unwrap_or(0)
}

pub fn epoch_us_to_rfc3339(epoch_us: u128) -> String {
    let total_secs = (epoch_us / 1_000_000) as i64;
    let micros = (epoch_us % 1_000_000) as u32;
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
        year, month, day, hour, minute, second, micros
    )
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year, m as u32, d as u32)
}

fn gen_id(prefix: &str) -> String {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}_{:x}_{:x}", prefix, now_epoch_us(), n)
}

fn is_sensitive_key(key: &str) -> bool {
    let kl = key.to_ascii_lowercase();
    SENSITIVE_KEYS.iter().any(|sk| kl.contains(sk))
}

pub fn sanitize_query_string(raw_query: &str) -> String {
    if raw_query.trim().is_empty() {
        return String::new();
    }
    let mut out = Vec::new();
    for pair in raw_query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some(eq) = pair.find('=') {
            let k = &pair[..eq];
            if is_sensitive_key(k) {
                out.push(format!("{}=***REDACTED***", k));
            } else {
                out.push(pair.to_string());
            }
        } else {
            out.push(pair.to_string());
        }
    }
    out.join("&")
}

pub fn sanitize_url(raw_url: &str) -> String {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Some(q_idx) = trimmed.find('?') {
        let base = &trimmed[..q_idx];
        let qs = sanitize_query_string(&trimmed[q_idx + 1..]);
        if qs.is_empty() {
            base.to_string()
        } else {
            format!("{}?{}", base, qs)
        }
    } else {
        trimmed.to_string()
    }
}

fn split_url_host_path(url: &str) -> (String, String) {
    let without_scheme = url
        .find("://")
        .map(|i| &url[i + 3..])
        .unwrap_or(url);
    let without_query = without_scheme.split('?').next().unwrap_or(without_scheme);
    match without_query.find('/') {
        Some(idx) => (without_query[..idx].to_string(), without_query[idx..].to_string()),
        None => (without_query.to_string(), "/".to_string()),
    }
}

fn extract_json_error(raw: &str) -> Option<String> {
    for key in ["\"error\"", "\"message\"", "\"detail\""] {
        if let Some(pos) = raw.find(key) {
            let after_key = &raw[pos + key.len()..];
            if let Some(colon) = after_key.find(':') {
                let rest = after_key[colon + 1..].trim_start();
                if let Some(stripped) = rest.strip_prefix('"') {
                    let mut val = String::new();
                    let mut escaped = false;
                    for ch in stripped.chars() {
                        if escaped {
                            val.push(ch);
                            escaped = false;
                        } else if ch == '\\' {
                            escaped = true;
                        } else if ch == '"' {
                            let clean = val.trim();
                            if !clean.is_empty() {
                                return Some(clean.chars().take(400).collect());
                            }
                            break;
                        } else {
                            val.push(ch);
                        }
                    }
                }
            }
        }
    }
    None
}

fn is_private_ip(raw: &str) -> bool {
    match raw.trim().parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.is_unspecified()
        }
        Ok(IpAddr::V6(v6)) => {
            let segs = v6.segments();
            v6.is_loopback()
                || v6.is_unspecified()
                || (segs[0] & 0xfe00) == 0xfc00
                || (segs[0] & 0xffc0) == 0xfe80
        }
        Err(_) => true,
    }
}

pub fn extract_client_ip(lower_headers: &HashMap<String, String>, remote: Option<&str>) -> String {
    let mut candidates = Vec::new();
    for key in ["cf-connecting-ip", "true-client-ip"] {
        if let Some(v) = lower_headers.get(key) {
            if !v.trim().is_empty() {
                candidates.push(v.trim().to_string());
            }
        }
    }
    if let Some(xff) = lower_headers.get("x-forwarded-for") {
        for part in xff.split(',') {
            if !part.trim().is_empty() {
                candidates.push(part.trim().to_string());
            }
        }
    }
    if let Some(real) = lower_headers.get("x-real-ip") {
        if !real.trim().is_empty() {
            candidates.push(real.trim().to_string());
        }
    }
    if let Some(r) = remote {
        if !r.trim().is_empty() {
            candidates.push(r.trim().to_string());
        }
    }
    for ip in &candidates {
        if !is_private_ip(ip) {
            return ip.clone();
        }
    }
    candidates.into_iter().next().unwrap_or_default()
}

pub fn sanitize_payload_str(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out = trimmed.chars().take(2000).collect::<String>();
    for key in SENSITIVE_KEYS {
        let needle = format!("\"{}\"", key);
        let mut search_from = 0usize;
        loop {
            let lower = out.to_ascii_lowercase();
            let Some(rel) = lower[search_from..].find(&needle) else {
                break;
            };
            let pos = search_from + rel;
            let after = pos + needle.len();
            if let Some(colon_rel) = out[after..].find(':') {
                let val_start = after + colon_rel + 1;
                let rest = out[val_start..].trim_start();
                let abs_start = val_start + (out[val_start..].len() - rest.len());
                if let Some(stripped) = rest.strip_prefix('"') {
                    let mut end_offset = None;
                    let mut esc = false;
                    for (idx, ch) in stripped.char_indices() {
                        if esc {
                            esc = false;
                        } else if ch == '\\' {
                            esc = true;
                        } else if ch == '"' {
                            end_offset = Some(idx);
                            break;
                        }
                    }
                    if let Some(end_q) = end_offset {
                        let abs_end = abs_start + 1 + end_q + 1;
                        let replacement = "\"***REDACTED***\"";
                        out.replace_range(abs_start..abs_end, replacement);
                        search_from = abs_start + replacement.len();
                        continue;
                    }
                }
            }
            search_from = after;
        }
    }
    Some(out)
}

pub fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn serialize_batch(trace_id: &str, cfg: &Config, spans: &[Span]) -> String {
    let root_name = spans
        .iter()
        .find(|s| s.parent_span_id.is_none())
        .or_else(|| spans.first())
        .map(|s| s.name.as_str())
        .unwrap_or("rust.trace");
    let spans_json: Vec<String> = spans
        .iter()
        .map(|s| {
            let parent = match &s.parent_span_id {
                Some(p) => format!("\"{}\"", json_escape(p)),
                None => "null".to_string(),
            };
            let attrs: Vec<String> = s
                .attributes
                .iter()
                .map(|(k, v)| format!("\"{}\":\"{}\"", json_escape(k), json_escape(v)))
                .collect();
            let mut extra = String::new();
            if let Some(ref em) = s.error_message {
                extra.push_str(&format!(",\"error_message\":\"{}\"", json_escape(em)));
            }
            if let Some(ref fp) = s.file_path {
                extra.push_str(&format!(",\"file_path\":\"{}\"", json_escape(fp)));
            }
            if let Some(ln) = s.line_number {
                extra.push_str(&format!(",\"line_number\":{}", ln));
            }
            if let Some(ref inp) = s.input_payload {
                extra.push_str(&format!(",\"input_payload\":\"{}\"", json_escape(inp)));
            }
            if let Some(ref outp) = s.output_payload {
                extra.push_str(&format!(",\"output_payload\":\"{}\"", json_escape(outp)));
            }
            format!(
                "{{\"trace_id\":\"{}\",\"span_id\":\"{}\",\"parent_span_id\":{},\"name\":\"{}\",\"kind\":\"{}\",\"start_time\":\"{}\",\"end_time\":\"{}\",\"duration_ms\":{},\"status_code\":\"{}\",\"attributes\":{{{}}}{}}}",
                json_escape(&s.trace_id),
                json_escape(&s.span_id),
                parent,
                json_escape(&s.name),
                json_escape(&s.kind),
                epoch_us_to_rfc3339(s.start_time_epoch_us),
                epoch_us_to_rfc3339(s.end_time_epoch_us),
                s.duration_ms,
                json_escape(&s.status_code),
                attrs.join(","),
                extra
            )
        })
        .collect();
    format!(
        "{{\"trace_id\":\"{}\",\"name\":\"{}\",\"service_name\":\"{}\",\"environment\":\"{}\",\"spans\":[{}]}}",
        json_escape(trace_id),
        json_escape(root_name),
        json_escape(&cfg.service_name),
        json_escape(&cfg.environment),
        spans_json.join(",")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traces_http_nests_db_redacts_secrets_and_prefers_public_ip() {
        let client = Client::new(Config {
            api_key: "obz_test_rust".to_string(),
            ingest_url: DEFAULT_INGEST_URL.to_string(),
            service_name: "rust-orders-api".to_string(),
            environment: "production".to_string(),
        });
        let captured = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let cap_clone = Arc::clone(&captured);
        client.set_transport(move |path, body| {
            cap_clone
                .lock()
                .unwrap()
                .push((path.to_string(), body.to_string()));
        });

        // 1. /health ignored
        let _ = client.trace_http_request("GET", "/health", &HashMap::new(), Some("127.0.0.1"), || {
            let _ = client.trace_db("postgresql", "SELECT 1", || Ok(()));
            Ok(200)
        });
        assert_eq!(client.flush(), 0);

        // 2. Real request with DB span, payload redaction, query redaction, public IP
        let mut headers = HashMap::new();
        headers.insert("X-Real-IP".to_string(), "10.0.0.5".to_string());
        headers.insert("X-Forwarded-For".to_string(), "10.0.0.2, 159.195.42.80".to_string());
        let status = client
            .trace_http_request_with_payloads(
                "POST",
                "/api/orders?page=1&token=leak_query",
                &headers,
                Some("127.0.0.1"),
                Some("{\"sku\":\"OBZ-RS\",\"password\":\"secret_rs\",\"api_key\":\"sk_rs_999\"}"),
                || {
                    client.trace_db("postgresql", "SELECT * FROM rust_orders", || Ok(1))?;
                    Ok((201, Some("{\"ok\":true,\"token\":\"resp_rs_secret\"}".to_string())))
                },
            )
            .unwrap();
        assert_eq!(status, 201);
        assert_eq!(client.flush(), 2);

        // 3. Worker job + external + metrics/logs
        let _ = client.observe_job("CRON sync_rust_ledger", HashMap::new(), || {
            client.trace_external("GET", "https://httpbin.org/get?api_key=leak_ext", || Ok(200))
        });
        assert_eq!(client.flush(), 2);
        client.record_metric("rust.orders.count", 3.0, "orders", "gauge", HashMap::new());
        client.record_log("INFO", "Rust test log", HashMap::new());

        let sent = captured.lock().unwrap();
        assert_eq!(sent.len(), 4);
        assert_eq!(sent[0].0, "/api/v1/telemetry/ingest");
        assert!(sent[0].1.contains("\"http.client_ip\":\"159.195.42.80\""));
        assert!(!sent[0].1.contains("secret_rs"));
        assert!(!sent[0].1.contains("sk_rs_999"));
        assert!(!sent[0].1.contains("resp_rs_secret"));
        assert!(!sent[0].1.contains("leak_query"));
        assert!(sent[0].1.contains("Z\""));
        assert!(!sent[1].1.contains("leak_ext"));
        assert_eq!(sent[2].0, "/api/v1/telemetry/metrics");
        assert_eq!(sent[3].0, "/api/v1/telemetry/logs");
    }
}
