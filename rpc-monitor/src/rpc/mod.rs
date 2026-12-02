pub mod methods;

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use std::io::Write;

use flate2::write::GzDecoder;
use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING, PRAGMA,
};
use reqwest::StatusCode;
use serde_json::Value;
use tokio::sync::Semaphore;

static LARGE_PARSE_GATE: Semaphore = Semaphore::const_new(2);

use crate::config::GpaTarget;
use crate::rpc::methods::RpcMethod;

#[derive(Debug, Clone, Default)]
pub struct RequestContext {
    pub tip_slot: Option<u64>,
    pub recent_signature: Option<String>,
    pub archival_signature: Option<String>,
    pub recent_accounts: Vec<String>,
    pub gpa_target: Option<GpaTarget>,
    pub gsfa_anchor: Option<(u64, String)>,
}

#[derive(Debug, Clone)]
pub struct CallResult {
    pub latency: Duration,
    pub status: CallStatus,
    pub observed_slot: Option<u64>,
    pub signature: Option<String>,
    pub archival_signature: Option<String>,
    pub accounts: Vec<String>,
    pub claim: Option<ClaimPayload>,
    pub endpoint_ip: Option<IpAddr>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimPayload {
    Blockhash {
        slot: u64,
        blockhash: String,
    },
    Accounts {
        slot: Option<u64>,
        count: u64,
        sample: Vec<AccountSample>,
        target: GpaTarget,
    },
    Transaction {
        slot: u64,
        signature: String,
    },
    Clock {
        slot: u64,
        unix_timestamp: i64,
    },
}

impl ClaimPayload {
    pub fn slot(&self) -> Option<u64> {
        match self {
            Self::Blockhash { slot, .. }
            | Self::Transaction { slot, .. }
            | Self::Clock { slot, .. } => Some(*slot),
            Self::Accounts { slot, .. } => *slot,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountSample {
    pub pubkey: String,
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawResponse {
    Result(Value),
    RpcError(i64),
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallStatus {
    Success,
    Skipped,
    Error(ErrorKind),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    Timeout,
    Transport,
    HttpStatus(u16),
    RpcError(i64),
    Decode,
    Empty,
    Stale,
}

impl CallStatus {
    #[inline]
    pub const fn is_success(self) -> bool {
        matches!(self, Self::Success)
    }

    const fn is_client_side(self) -> bool {
        matches!(self, Self::Error(ErrorKind::HttpStatus(400..=499)))
    }

    #[inline]
    pub const fn label(self) -> &'static str {
        if self.is_client_side() {
            return "skipped";
        }
        match self {
            Self::Success => "success",
            Self::Skipped => "skipped",
            Self::Error(_) => "error",
        }
    }

    #[inline]
    pub const fn is_error(self) -> bool {
        matches!(self, Self::Error(_)) && !self.is_client_side()
    }

    #[inline]
    pub const fn error_kind(self) -> Option<&'static str> {
        match self {
            Self::Success | Self::Skipped => None,
            Self::Error(kind) => Some(kind.as_str()),
        }
    }
}

impl ErrorKind {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::HttpStatus(code) => match code {
                429 => "http_429",
                400..=499 => "http_4xx",
                500..=599 => "http_5xx",
                _ => "http_status",
            },
            Self::RpcError(code) => match code {
                -32004 => "rpc_block_unavailable",
                -32005 => "rpc_node_unhealthy",
                -32007 | -32009 => "rpc_slot_skipped",
                -32011 => "rpc_tx_history_unavailable",
                -32601 => "rpc_method_not_found",
                -32602 => "rpc_invalid_params",
                _ => "rpc_error",
            },
            Self::Decode => "decode",
            Self::Empty => "empty",
            Self::Stale => "stale",
        }
    }
}

const LARGE_BODY_BYTES: usize = 128 * 1024;

pub struct RpcClient {
    timeout: Duration,
    fallback: reqwest::Client,
    clients: Mutex<HashMap<String, reqwest::Client>>,
    next_id: AtomicU64,
}

impl RpcClient {
    pub fn new(request_timeout: Duration) -> reqwest::Result<Self> {
        let fallback = Self::build_client(request_timeout)?;
        Ok(Self {
            timeout: request_timeout,
            fallback,
            clients: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        })
    }

    fn build_client(request_timeout: Duration) -> reqwest::Result<reqwest::Client> {
        let mut headers = HeaderMap::new();
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
        reqwest::Client::builder()
            .timeout(request_timeout)
            .default_headers(headers)
            .tcp_nodelay(true)
            .http1_only()
            .build()
    }

    fn client_for(&self, url: &str) -> reqwest::Client {
        let mut clients = self.clients.lock().unwrap();
        if let Some(client) = clients.get(url) {
            return client.clone();
        }
        let client = Self::build_client(self.timeout).unwrap_or_else(|_| self.fallback.clone());
        clients.insert(url.to_owned(), client.clone());
        client
    }

    pub async fn raw_call(&self, url: &str, method: &str, params: Value) -> Option<Value> {
        match self.raw_call_checked(url, method, params).await {
            RawResponse::Result(value) => Some(value),
            _ => None,
        }
    }

    pub async fn raw_call_checked(&self, url: &str, method: &str, params: Value) -> RawResponse {
        self.raw_call_timed(url, method, params, None).await.0
    }

    /// The latency stops at the last body chunk, before the join and the parse, as in `call`.
    pub async fn raw_call_timed(
        &self,
        url: &str,
        method: &str,
        params: Value,
        timeout: Option<Duration>,
    ) -> (RawResponse, Duration) {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": self.next_id.fetch_add(1, Ordering::Relaxed),
            "method": method,
            "params": params,
        });
        let http = self.client_for(url);
        let mut request = http.post(url).json(&body);
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        let start = Instant::now();
        let Ok(response) = request.send().await else {
            return (RawResponse::Unavailable, start.elapsed());
        };
        if !response.status().is_success() {
            return (RawResponse::Unavailable, start.elapsed());
        }
        let (body, latency) = read_body(response, start).await;
        let Ok(bytes) = body else {
            return (RawResponse::Unavailable, latency);
        };
        let mut json: Value = if bytes.len() >= LARGE_BODY_BYTES {
            let _permit = LARGE_PARSE_GATE.acquire().await;
            match tokio::task::spawn_blocking(move || serde_json::from_slice(&bytes)).await {
                Ok(Ok(json)) => json,
                _ => return (RawResponse::Unavailable, latency),
            }
        } else {
            match serde_json::from_slice(&bytes) {
                Ok(json) => json,
                Err(_) => return (RawResponse::Unavailable, latency),
            }
        };
        if let Some(error) = json.get("error") {
            let code = error.get("code").and_then(Value::as_i64).unwrap_or(0);
            return (RawResponse::RpcError(code), latency);
        }
        let response = match json.get_mut("result") {
            Some(value) => RawResponse::Result(value.take()),
            None => RawResponse::Unavailable,
        };
        (response, latency)
    }

    pub async fn call(
        &self,
        url: &str,
        method: RpcMethod,
        ctx: &RequestContext,
        timeout: Option<Duration>,
    ) -> Option<CallResult> {
        let params = method.build_params(ctx)?;
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": self.next_id.fetch_add(1, Ordering::Relaxed),
            "method": method.rpc_name(),
            "params": params,
        });

        let http = self.client_for(url);
        let mut request = http.post(url).json(&body);
        if method.gzip() {
            request = request.header(ACCEPT_ENCODING, "gzip");
        }
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        let start = Instant::now();
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return Some(CallResult {
                    latency: start.elapsed(),
                    status: CallStatus::Error(send_error_kind(&error)),
                    observed_slot: None,
                    signature: None,
                    archival_signature: None,
                    accounts: Vec::new(),
                    claim: None,
                    endpoint_ip: None,
                });
            }
        };

        let http_status = response.status();
        let endpoint_ip = response.remote_addr().map(|addr| addr.ip());
        let (body, latency) = read_body(response, start).await;

        let parsed = match body {
            Ok(bytes) if bytes.len() >= LARGE_BODY_BYTES => {
                let ctx = ctx.clone();
                let _permit = LARGE_PARSE_GATE.acquire().await;
                match tokio::task::spawn_blocking(move || {
                    classify(http_status, &bytes, method, &ctx)
                })
                .await
                {
                    Ok(parsed) => parsed,
                    Err(_) => Parsed::error(ErrorKind::Transport),
                }
            }
            Ok(bytes) => classify(http_status, &bytes, method, ctx),
            Err(kind) => Parsed::error(kind),
        };
        Some(CallResult {
            latency,
            status: parsed.status,
            observed_slot: parsed.observed_slot,
            signature: parsed.signature,
            archival_signature: parsed.archival_signature,
            accounts: parsed.accounts,
            claim: parsed.claim,
            endpoint_ip,
        })
    }
}

struct Parsed {
    status: CallStatus,
    observed_slot: Option<u64>,
    signature: Option<String>,
    archival_signature: Option<String>,
    accounts: Vec<String>,
    claim: Option<ClaimPayload>,
}

impl Parsed {
    fn error(kind: ErrorKind) -> Self {
        Self {
            status: CallStatus::Error(kind),
            observed_slot: None,
            signature: None,
            archival_signature: None,
            accounts: Vec::new(),
            claim: None,
        }
    }
}

/// Largest inflated body. The largest check body, the gPA Vote111 target, is 19.2 MB.
const MAX_INFLATED_BYTES: usize = 128 * 1024 * 1024;

/// Reads the body chunk by chunk. The latency stops at the last chunk, before the chunks are joined.
/// A gzip body goes to `read_gzip_body`.
async fn read_body(
    mut response: reqwest::Response,
    start: Instant,
) -> (Result<Vec<u8>, ErrorKind>, Duration) {
    let gzip = response
        .headers()
        .get(CONTENT_ENCODING)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"gzip"));
    if gzip {
        return read_gzip_body(response, start).await;
    }
    let mut chunks = Vec::new();
    let mut len = 0;
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                len += chunk.len();
                chunks.push(chunk);
            }
            Ok(None) => break,
            Err(_) => return (Err(ErrorKind::Transport), start.elapsed()),
        }
    }
    let latency = start.elapsed();
    let mut body = Vec::with_capacity(len);
    for chunk in &chunks {
        body.extend_from_slice(chunk);
    }
    (Ok(body), latency)
}

/// Inflates a gzip body on a blocking thread as it arrives, so the provider's runtime stays free.
/// The latency stops after the inflate, as for a real client.
async fn read_gzip_body(
    mut response: reqwest::Response,
    start: Instant,
) -> (Result<Vec<u8>, ErrorKind>, Duration) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut inflated = tokio::task::spawn_blocking(move || inflate(rx, MAX_INFLATED_BYTES));
    loop {
        tokio::select! {
            biased;
            // The inflate ends before the body only on a bad or oversized body.
            early = &mut inflated => {
                return (early.unwrap_or(Err(ErrorKind::Decode)), start.elapsed());
            }
            chunk = response.chunk() => match chunk {
                Ok(Some(chunk)) => {
                    let _ = tx.send(chunk);
                }
                Ok(None) => break,
                Err(_) => return (Err(ErrorKind::Transport), start.elapsed()),
            },
        }
    }
    drop(tx);
    let body = inflated.await.unwrap_or(Err(ErrorKind::Decode));
    (body, start.elapsed())
}

/// Inflates the gzip chunks until the sender drops. A bad body, or one over `limit` bytes, is a `Decode` error.
fn inflate(
    mut chunks: tokio::sync::mpsc::UnboundedReceiver<impl AsRef<[u8]>>,
    limit: usize,
) -> Result<Vec<u8>, ErrorKind> {
    let mut inflater = GzDecoder::new(CappedBody {
        body: Vec::new(),
        limit,
    });
    while let Some(chunk) = chunks.blocking_recv() {
        inflater
            .write_all(chunk.as_ref())
            .map_err(|_| ErrorKind::Decode)?;
    }
    inflater
        .finish()
        .map(|capped| capped.body)
        .map_err(|_| ErrorKind::Decode)
}

/// A `Vec` writer that fails when the body would pass `limit` bytes.
struct CappedBody {
    body: Vec<u8>,
    limit: usize,
}

impl Write for CappedBody {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.body.len() + buf.len() > self.limit {
            return Err(std::io::Error::other("inflated body over the limit"));
        }
        self.body.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const SLOT_SKIPPED: i64 = -32007;
const SLOT_SKIPPED_LONG_TERM: i64 = -32009;

fn send_error_kind(error: &reqwest::Error) -> ErrorKind {
    if error.is_timeout() {
        ErrorKind::Timeout
    } else {
        ErrorKind::Transport
    }
}

fn classify(status: StatusCode, body: &[u8], method: RpcMethod, ctx: &RequestContext) -> Parsed {
    if !status.is_success() {
        return Parsed::error(ErrorKind::HttpStatus(status.as_u16()));
    }
    let Ok(json) = serde_json::from_slice::<Value>(body) else {
        return Parsed::error(ErrorKind::Decode);
    };
    if let Some(error) = json.get("error") {
        let code = error.get("code").and_then(Value::as_i64).unwrap_or(0);
        if matches!(code, SLOT_SKIPPED | SLOT_SKIPPED_LONG_TERM) && method.probes_fixed_slot() {
            return Parsed {
                status: CallStatus::Skipped,
                observed_slot: None,
                signature: None,
                archival_signature: None,
                accounts: Vec::new(),
                claim: None,
            };
        }
        return Parsed::error(ErrorKind::RpcError(code));
    }
    let Some(result) = json.get("result") else {
        return Parsed::error(ErrorKind::Decode);
    };
    if !method.is_valid_result(result, ctx) {
        return Parsed::error(ErrorKind::Empty);
    }
    let anchored_gsfa =
        matches!(method, RpcMethod::GetSignaturesForAddress) && ctx.gsfa_anchor.is_some();
    Parsed {
        status: CallStatus::Success,
        observed_slot: (!anchored_gsfa)
            .then(|| method.observed_slot(result))
            .flatten(),
        signature: (!anchored_gsfa)
            .then(|| method.recent_signature(result))
            .flatten(),
        archival_signature: method.archival_signature(result),
        accounts: method.recent_accounts(result),
        claim: (!anchored_gsfa)
            .then(|| method.claim_payload(result, ctx))
            .flatten(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[tokio::test]
    async fn large_parse_gate_bounds_concurrency() {
        use std::sync::atomic::AtomicUsize;
        let in_flight = std::sync::Arc::new(AtomicUsize::new(0));
        let peak = std::sync::Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let in_flight = in_flight.clone();
            let peak = peak.clone();
            handles.push(tokio::spawn(async move {
                let _permit = LARGE_PARSE_GATE.acquire().await;
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::task::spawn_blocking(|| {
                    std::thread::sleep(Duration::from_millis(20));
                })
                .await
                .unwrap();
                in_flight.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) <= 2);
    }

    /// Answers each POST with `body` after `delay`, one connection per request.
    fn rpc_server(delay: Duration, body: Vec<u8>) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                let head_end = loop {
                    if let Some(i) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    let n = stream.read(&mut buf).unwrap();
                    request.extend_from_slice(&buf[..n]);
                };
                let content_length = String::from_utf8_lossy(&request[..head_end])
                    .lines()
                    .find_map(|l| {
                        let (name, value) = l.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                while request.len() < head_end + content_length {
                    let n = stream.read(&mut buf).unwrap();
                    request.extend_from_slice(&buf[..n]);
                }
                std::thread::sleep(delay);
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes());
                let _ = stream.write_all(&body);
            }
        });
        format!("http://{addr}/")
    }

    #[tokio::test]
    async fn raw_call_timed_timeout_overrides_the_client_timeout() {
        let url = rpc_server(
            Duration::from_millis(150),
            br#"{"jsonrpc":"2.0","result":7,"id":1}"#.to_vec(),
        );
        let client = RpcClient::new(Duration::from_millis(50)).unwrap();
        let (resp, _) = client
            .raw_call_timed(&url, "getSlot", serde_json::json!([]), None)
            .await;
        assert!(matches!(resp, RawResponse::Unavailable));
        let (resp, latency) = client
            .raw_call_timed(
                &url,
                "getSlot",
                serde_json::json!([]),
                Some(Duration::from_secs(2)),
            )
            .await;
        assert!(matches!(resp, RawResponse::Result(ref v) if v == 7));
        assert!(latency >= Duration::from_millis(150));
    }

    #[tokio::test]
    async fn raw_call_timed_latency_excludes_the_parse_gate_wait() {
        let filler = "x".repeat(2 * LARGE_BODY_BYTES);
        let body = format!(r#"{{"jsonrpc":"2.0","result":"{filler}","id":1}}"#);
        let url = rpc_server(Duration::ZERO, body.into_bytes());
        let client = RpcClient::new(Duration::from_secs(5)).unwrap();
        let hold = Duration::from_millis(500);
        let permits = LARGE_PARSE_GATE.acquire_many(2).await.unwrap();
        let start = Instant::now();
        let release = tokio::spawn(async move {
            tokio::time::sleep(hold).await;
            drop(permits);
        });
        let (resp, latency) = client
            .raw_call_timed(&url, "getBlock", serde_json::json!([]), None)
            .await;
        let total = start.elapsed();
        release.await.unwrap();
        assert!(matches!(resp, RawResponse::Result(ref v) if v.as_str() == Some(filler.as_str())));
        assert!(
            total >= hold,
            "the call returned before the gate opened: {total:?}"
        );
        assert!(
            latency < hold / 2,
            "latency includes the gate wait: {latency:?}"
        );
    }

    #[test]
    fn success_extracts_slot_for_get_slot() {
        let parsed = classify(
            StatusCode::OK,
            &body(r#"{"jsonrpc":"2.0","result":12345,"id":1}"#),
            RpcMethod::GetSlot,
            &RequestContext::default(),
        );
        assert!(parsed.status.is_success());
        assert_eq!(parsed.observed_slot, Some(12345));
    }

    #[test]
    fn success_extracts_context_slot_for_latest_blockhash() {
        let parsed = classify(
            StatusCode::OK,
            &body(
                r#"{"jsonrpc":"2.0","result":{"context":{"slot":999},"value":{"blockhash":"abc"}},"id":1}"#,
            ),
            RpcMethod::GetLatestBlockhash,
            &RequestContext::default(),
        );
        assert!(parsed.status.is_success());
        assert_eq!(parsed.observed_slot, Some(999));
    }

    #[test]
    fn empty_result_on_200_is_an_empty_error_not_success() {
        let parsed = classify(
            StatusCode::OK,
            &body(r#"{"jsonrpc":"2.0","result":{"context":{"slot":1},"value":[]},"id":1}"#),
            RpcMethod::GetProgramAccounts,
            &RequestContext::default(),
        );
        assert_eq!(parsed.status, CallStatus::Error(ErrorKind::Empty));
        assert_eq!(parsed.observed_slot, None);
    }

    #[test]
    fn success_extracts_signature_for_signature_query() {
        let parsed = classify(
            StatusCode::OK,
            &body(r#"{"jsonrpc":"2.0","result":[{"signature":"abc","slot":5}],"id":1}"#),
            RpcMethod::GetSignaturesForAddress,
            &RequestContext::default(),
        );
        assert_eq!(parsed.signature, Some("abc".to_string()));
    }

    #[test]
    fn anchored_signature_query_yields_no_claim_slot_or_harvest() {
        let ctx = RequestContext {
            gsfa_anchor: Some((100, "anchor".to_string())),
            ..RequestContext::default()
        };
        let parsed = classify(
            StatusCode::OK,
            &body(r#"{"jsonrpc":"2.0","result":[{"signature":"old","slot":50}],"id":1}"#),
            RpcMethod::GetSignaturesForAddress,
            &ctx,
        );
        assert_eq!(parsed.status, CallStatus::Success);
        assert_eq!(parsed.signature, None);
        assert_eq!(parsed.observed_slot, None);
        assert!(parsed.claim.is_none());
    }

    #[test]
    fn anchored_signature_query_rejects_slots_at_or_past_the_anchor() {
        let ctx = RequestContext {
            gsfa_anchor: Some((100, "anchor".to_string())),
            ..RequestContext::default()
        };
        let parsed = classify(
            StatusCode::OK,
            &body(r#"{"jsonrpc":"2.0","result":[{"signature":"new","slot":100}],"id":1}"#),
            RpcMethod::GetSignaturesForAddress,
            &ctx,
        );
        assert_eq!(parsed.status, CallStatus::Error(ErrorKind::Empty));
    }

    #[test]
    fn skipped_slot_rpc_errors_are_not_provider_errors() {
        for code in [-32007i64, -32009] {
            let parsed = classify(
                StatusCode::OK,
                &body(&format!(
                    r#"{{"jsonrpc":"2.0","error":{{"code":{code},"message":"Slot 1 was skipped"}},"id":1}}"#
                )),
                RpcMethod::GetBlockRecent,
                &RequestContext::default(),
            );
            assert_eq!(parsed.status, CallStatus::Skipped);
        }
        assert_eq!(CallStatus::Skipped.label(), "skipped");
        assert_eq!(CallStatus::Skipped.error_kind(), None);
        assert!(!CallStatus::Skipped.is_success());
        assert!(!CallStatus::Skipped.is_error());
    }

    #[test]
    fn skipped_slot_codes_stay_errors_on_non_fixed_slot_methods() {
        let parsed = classify(
            StatusCode::OK,
            &body(
                r#"{"jsonrpc":"2.0","error":{"code":-32007,"message":"Slot 1 was skipped"},"id":1}"#,
            ),
            RpcMethod::GetTransactionRecent,
            &RequestContext::default(),
        );
        assert_eq!(
            parsed.status,
            CallStatus::Error(ErrorKind::RpcError(-32007))
        );
    }

    #[test]
    fn json_rpc_error_is_classified_with_code() {
        let parsed = classify(
            StatusCode::OK,
            &body(r#"{"jsonrpc":"2.0","error":{"code":-32005,"message":"unhealthy"},"id":1}"#),
            RpcMethod::GetHealth,
            &RequestContext::default(),
        );
        assert_eq!(
            parsed.status,
            CallStatus::Error(ErrorKind::RpcError(-32005))
        );
        assert_eq!(parsed.observed_slot, None);
    }

    #[test]
    fn non_success_http_status_is_an_error() {
        let parsed = classify(
            StatusCode::INTERNAL_SERVER_ERROR,
            &body("upstream down"),
            RpcMethod::GetSlot,
            &RequestContext::default(),
        );
        assert_eq!(parsed.status, CallStatus::Error(ErrorKind::HttpStatus(500)));
    }

    #[test]
    fn http_error_kind_buckets_by_code() {
        assert_eq!(ErrorKind::HttpStatus(429).as_str(), "http_429");
        assert_eq!(ErrorKind::HttpStatus(400).as_str(), "http_4xx");
        assert_eq!(ErrorKind::HttpStatus(403).as_str(), "http_4xx");
        assert_eq!(ErrorKind::HttpStatus(503).as_str(), "http_5xx");
        assert_eq!(ErrorKind::Stale.as_str(), "stale");
    }

    #[test]
    fn known_rpc_codes_get_named_error_kinds() {
        assert_eq!(
            ErrorKind::RpcError(-32004).as_str(),
            "rpc_block_unavailable"
        );
        assert_eq!(ErrorKind::RpcError(-32005).as_str(), "rpc_node_unhealthy");
        assert_eq!(ErrorKind::RpcError(-32007).as_str(), "rpc_slot_skipped");
        assert_eq!(ErrorKind::RpcError(-32009).as_str(), "rpc_slot_skipped");
        assert_eq!(
            ErrorKind::RpcError(-32011).as_str(),
            "rpc_tx_history_unavailable"
        );
        assert_eq!(ErrorKind::RpcError(-32601).as_str(), "rpc_method_not_found");
        assert_eq!(ErrorKind::RpcError(-32602).as_str(), "rpc_invalid_params");
        assert_eq!(ErrorKind::RpcError(-99999).as_str(), "rpc_error");
    }

    #[test]
    fn http_4xx_is_neutral_not_a_provider_error() {
        for code in [400, 401, 403, 404, 429] {
            let status = CallStatus::Error(ErrorKind::HttpStatus(code));
            assert_eq!(status.label(), "skipped");
            assert!(!status.is_error());
            assert!(!status.is_success());
        }
        assert_eq!(
            CallStatus::Error(ErrorKind::HttpStatus(429)).error_kind(),
            Some("http_429")
        );
        let server_side = CallStatus::Error(ErrorKind::HttpStatus(503));
        assert_eq!(server_side.label(), "error");
        assert!(server_side.is_error());
    }

    #[test]
    fn malformed_body_is_a_decode_error() {
        let parsed = classify(
            StatusCode::OK,
            &body("not json"),
            RpcMethod::GetSlot,
            &RequestContext::default(),
        );
        assert_eq!(parsed.status, CallStatus::Error(ErrorKind::Decode));
    }

    #[test]
    fn status_labels_and_error_kinds() {
        assert_eq!(CallStatus::Success.label(), "success");
        assert_eq!(CallStatus::Success.error_kind(), None);
        assert_eq!(
            CallStatus::Error(ErrorKind::Timeout).error_kind(),
            Some("timeout")
        );
    }

    #[tokio::test]
    async fn read_body_joins_chunks_in_order() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap();
                request.extend_from_slice(&buf[..n]);
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")
                .unwrap();
            for part in ["ab", "cd", "ef"] {
                write!(stream, "{:x}\r\n{part}\r\n", part.len()).unwrap();
                stream.flush().unwrap();
                std::thread::sleep(Duration::from_millis(5));
            }
            stream.write_all(b"0\r\n\r\n").unwrap();
        });
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let start = Instant::now();
        let response = http.get(format!("http://{addr}/")).send().await.unwrap();
        let (body, latency) = read_body(response, start).await;
        assert_eq!(body.unwrap(), b"abcdef");
        assert!(latency >= Duration::from_millis(10));
        assert!(latency <= start.elapsed());
    }

    #[tokio::test]
    async fn read_body_inflates_a_gzip_body() {
        use flate2::{write::GzEncoder, Compression};
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(b"abcdef").unwrap();
        let gzipped = encoder.finish().unwrap();
        let addr = serve_gzip(gzipped.clone(), gzipped.len(), Duration::ZERO);
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let start = Instant::now();
        let response = http.get(format!("http://{addr}/")).send().await.unwrap();
        let (body, _) = read_body(response, start).await;
        assert_eq!(body.unwrap(), b"abcdef");
    }

    #[tokio::test]
    async fn read_body_does_not_wait_after_a_bad_gzip_body() {
        let addr = serve_gzip(b"this is not gzip".to_vec(), 1024, Duration::from_secs(5));
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let start = Instant::now();
        let response = http.get(format!("http://{addr}/")).send().await.unwrap();
        let (body, latency) = read_body(response, start).await;
        assert_eq!(body, Err(ErrorKind::Decode));
        assert!(latency < Duration::from_secs(2));
    }

    /// Serves one gzip response: `body` under a `content-length` of `len`, then holds the connection for `hold`.
    fn serve_gzip(body: Vec<u8>, len: usize, hold: Duration) -> std::net::SocketAddr {
        use std::io::Read;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap();
                request.extend_from_slice(&buf[..n]);
            }
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-encoding: gzip\r\ncontent-length: {len}\r\n\r\n"
            )
            .unwrap();
            stream.write_all(&body).unwrap();
            std::thread::sleep(hold);
        });
        addr
    }

    #[test]
    fn inflate_stops_at_the_limit() {
        use flate2::{write::GzEncoder, Compression};
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&[0u8; 4096]).unwrap();
        let gzipped = encoder.finish().unwrap();
        let run = |limit| {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            tx.send(gzipped.clone()).unwrap();
            drop(tx);
            inflate(rx, limit)
        };
        assert_eq!(run(4096).unwrap().len(), 4096);
        assert_eq!(run(1024), Err(ErrorKind::Decode));
    }

    #[test]
    fn only_the_gzip_check_asks_for_gzip() {
        let gzip = RpcMethod::GetProgramAccountsGzip;
        assert!(gzip.gzip());
        assert!(!RpcMethod::GetProgramAccounts.gzip());
        assert_eq!(gzip.label(), "getProgramAccounts_gzip");
        assert_eq!(gzip.rpc_name(), "getProgramAccounts");
    }
}
