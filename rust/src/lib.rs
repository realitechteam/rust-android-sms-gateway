//! Rust core of the SMS gateway.
//!
//! Owns the HTTP API, the message queue/state, the inbox and webhooks.
//! The Java shell (GatewayService) only does what needs the Android
//! framework: SmsManager for sending, and broadcast receivers for
//! sent/delivered reports and incoming SMS.

mod store;

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::path::PathBuf;
use std::sync::{mpsc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jni::objects::{GlobalRef, JClass, JObject, JString, JValue};
use jni::sys::{jint, jlong, jstring};
use jni::{JNIEnv, JavaVM};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tiny_http::{Header, Method, Request, Response, Server};

use store::{InboxQuery, MessageQuery, Store};

const MAX_BODY: usize = 64 * 1024;
/// Messages and inbox entries older than this are deleted.
const RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;
/// Page size limits for GET /message and GET /inbox.
const DEFAULT_LIMIT: u32 = 50;
const MAX_LIMIT: u32 = 500;

// ---------------------------------------------------------------- logging

#[cfg(target_os = "android")]
fn alog(msg: &str) {
    use std::ffi::{c_char, CString};
    #[link(name = "log")]
    extern "C" {
        fn __android_log_write(prio: i32, tag: *const c_char, text: *const c_char) -> i32;
    }
    let tag = CString::new("smsgw").unwrap();
    if let Ok(text) = CString::new(msg.replace('\0', "")) {
        unsafe { __android_log_write(4, tag.as_ptr(), text.as_ptr()) };
    }
}
#[cfg(not(target_os = "android"))]
fn alog(msg: &str) {
    eprintln!("smsgw: {msg}");
}

// ------------------------------------------------------------------ model

#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Pending,
    Processed,
    Sent,
    Delivered,
    Failed,
}

impl State {
    fn rank(self) -> u8 {
        match self {
            State::Pending => 0,
            State::Processed => 1,
            State::Sent => 2,
            State::Delivered => 3,
            State::Failed => 4,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            State::Pending => "Pending",
            State::Processed => "Processed",
            State::Sent => "Sent",
            State::Delivered => "Delivered",
            State::Failed => "Failed",
        }
    }
    /// Any state name, as stored in the database or given as a filter.
    fn from_db(s: &str) -> Option<State> {
        Some(match s {
            "Pending" => State::Pending,
            "Processed" => State::Processed,
            "Sent" => State::Sent,
            "Delivered" => State::Delivered,
            "Failed" => State::Failed,
            _ => return None,
        })
    }
    /// States the Java shell may report for a recipient.
    fn parse(s: &str) -> Option<State> {
        State::from_db(s).filter(|st| *st != State::Pending)
    }
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct Recipient {
    phone_number: String,
    state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct Message {
    id: String,
    state: State,
    text: String,
    recipients: Vec<Recipient>,
    created_at: u64,
}

impl Message {
    fn recompute_state(&mut self) {
        let live: Vec<State> = self
            .recipients
            .iter()
            .map(|r| r.state)
            .filter(|s| *s != State::Failed)
            .collect();
        self.state = live
            .into_iter()
            .min_by_key(|s| s.rank())
            .unwrap_or(State::Failed);
    }
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct Incoming {
    id: String,
    phone_number: String,
    message: String,
    received_at: u64,
}

#[derive(Serialize, Clone)]
struct Webhook {
    id: String,
    url: String,
    event: String,
}

/// Body of POST /message. Accepts the capcom6 shapes:
/// `{"textMessage":{"text":".."},"phoneNumbers":[..]}` and the older
/// `{"message":"..","phoneNumbers":[..]}`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendBody {
    text_message: Option<TextMessage>,
    message: Option<String>,
    phone_numbers: Vec<String>,
}
#[derive(Deserialize)]
struct TextMessage {
    text: String,
}

struct SendJob {
    key: String,
    phone: String,
    text: String,
}

struct Gateway {
    auth_header: Mutex<String>,
    store: Store,
    tx: Mutex<mpsc::Sender<SendJob>>,
    service: Mutex<Option<GlobalRef>>,
    started_at: u64,
}

static GW: OnceLock<Gateway> = OnceLock::new();
static COUNTER: AtomicU64 = AtomicU64::new(0);

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn new_id() -> String {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{:x}{:04x}", now_ms(), n & 0xffff)
}

fn base64(input: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        out.push(T[(n >> 18) as usize & 63] as char);
        out.push(T[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 { T[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if chunk.len() > 2 { T[n as usize & 63] as char } else { '=' });
    }
    out
}

/// Constant-time-ish comparison so the password can't be guessed byte by byte.
fn ct_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

// ------------------------------------------------------------------- HTTP

type Resp = Response<std::io::Cursor<Vec<u8>>>;

fn json_response(status: u16, body: Value) -> Resp {
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    Response::from_data(body.to_string().into_bytes())
        .with_status_code(status)
        .with_header(header)
}

fn error(status: u16, msg: &str) -> Resp {
    json_response(status, json!({ "message": msg }))
}

/// Logs a database error and turns it into a 500.
fn db_error(e: rusqlite::Error) -> Resp {
    alog(&format!("database error: {e}"));
    error(500, "database error")
}

/// A page of results, with the total match count in `X-Total-Count`.
fn page_response<T: Serialize>(list: &[T], total: u64) -> Resp {
    let h = Header::from_bytes("X-Total-Count", total.to_string()).unwrap();
    json_response(200, serde_json::to_value(list).unwrap_or(Value::Null)).with_header(h)
}

fn read_body(req: &mut Request) -> Result<Vec<u8>, &'static str> {
    let mut buf = Vec::new();
    req.as_reader()
        .take(MAX_BODY as u64 + 1)
        .read_to_end(&mut buf)
        .map_err(|_| "cannot read body")?;
    if buf.len() > MAX_BODY {
        return Err("body too large");
    }
    Ok(buf)
}

/// Decodes `%XX` in a query-string component. A literal `+` is kept as is
/// (not turned into a space) so `?phoneNumber=+84...` works unencoded.
fn url_decode(s: &str) -> String {
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => match (hex(b[i + 1]), hex(b[i + 2])) {
                (Some(h), Some(l)) => {
                    out.push(h << 4 | l);
                    i += 2;
                }
                _ => out.push(b'%'),
            },
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_params(url: &str) -> Vec<(String, String)> {
    let Some((_, q)) = url.split_once('?') else { return Vec::new() };
    q.split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (url_decode(k), url_decode(v))
        })
        .collect()
}

/// Shared paging and date-range params: `limit`, `offset`, `from`, `to`
/// (`from`/`to` are Unix milliseconds, inclusive).
struct Paging {
    limit: u32,
    offset: u32,
    from: Option<u64>,
    to: Option<u64>,
}

fn parse_paging(params: &[(String, String)]) -> Result<Paging, String> {
    let mut p = Paging { limit: DEFAULT_LIMIT, offset: 0, from: None, to: None };
    for (k, v) in params {
        let num = || v.parse::<u64>().map_err(|_| format!("{k} must be a non-negative integer"));
        match k.as_str() {
            "limit" => {
                let n = num()?;
                if n == 0 || n > MAX_LIMIT as u64 {
                    return Err(format!("limit must be 1..{MAX_LIMIT}"));
                }
                p.limit = n as u32;
            }
            "offset" => p.offset = num()?.min(u32::MAX as u64) as u32,
            "from" => p.from = Some(num()?),
            "to" => p.to = Some(num()?),
            _ => {}
        }
    }
    Ok(p)
}

fn valid_phone(p: &str) -> bool {
    !p.is_empty() && p.len() <= 20 && p.chars().enumerate().all(|(i, c)| c.is_ascii_digit() || (i == 0 && c == '+'))
}

fn handle(gw: &Gateway, req: &mut Request) -> Resp {
    let url = req.url().to_string();
    let path = url.split('?').next().unwrap_or("").trim_end_matches('/');
    let method = req.method().clone();

    // /health is open so you can check the box is alive without credentials.
    if method == Method::Get && path == "/health" {
        return json_response(
            200,
            json!({
                "status": "pass",
                "version": env!("CARGO_PKG_VERSION"),
                "uptimeMs": now_ms().saturating_sub(gw.started_at),
            }),
        );
    }

    let authorized = req
        .headers()
        .iter()
        .find(|h| h.field.equiv("Authorization"))
        .map(|h| ct_eq(h.value.as_str(), &gw.auth_header.lock().unwrap_or_else(|p| p.into_inner())))
        .unwrap_or(false);
    if !authorized {
        let www = Header::from_bytes("WWW-Authenticate", "Basic realm=\"sms-gateway\"").unwrap();
        return error(401, "unauthorized").with_header(www);
    }

    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    // `/messages` is accepted as an alias of `/message` (capcom6 uses both).
    let segs: Vec<&str> = segs.iter().map(|s| if *s == "messages" { "message" } else { *s }).collect();
    match (method, segs.as_slice()) {
        (Method::Post, ["message"]) => {
            let body = match read_body(req) {
                Ok(b) => b,
                Err(e) => return error(400, e),
            };
            let parsed: SendBody = match serde_json::from_slice(&body) {
                Ok(p) => p,
                Err(e) => return error(400, &format!("invalid JSON: {e}")),
            };
            let text = match parsed.text_message.map(|t| t.text).or(parsed.message) {
                Some(t) if !t.is_empty() => t,
                _ => return error(400, "textMessage.text is required"),
            };
            if parsed.phone_numbers.is_empty() || parsed.phone_numbers.len() > 50 {
                return error(400, "phoneNumbers must have 1..50 entries");
            }
            let mut numbers = Vec::new();
            for p in &parsed.phone_numbers {
                let p = p.trim();
                if !valid_phone(p) {
                    return error(400, &format!("invalid phone number: {p}"));
                }
                numbers.push(p.to_string());
            }
            match enqueue(gw, text, numbers) {
                Ok(msg) => json_response(202, serde_json::to_value(msg).unwrap_or(Value::Null)),
                Err(e) => db_error(e),
            }
        }
        (Method::Get, ["message"]) => {
            let params = query_params(&url);
            let paging = match parse_paging(&params) {
                Ok(p) => p,
                Err(e) => return error(400, &e),
            };
            let mut q = MessageQuery {
                limit: paging.limit,
                offset: paging.offset,
                from: paging.from,
                to: paging.to,
                ..Default::default()
            };
            if let Some((_, v)) = params.iter().find(|(k, _)| k == "state") {
                match State::from_db(v) {
                    Some(s) => q.state = Some(s),
                    None => return error(400, "state must be Pending, Processed, Sent, Delivered or Failed"),
                }
            }
            match gw.store.list_messages(&q) {
                Ok((list, total)) => page_response(&list, total),
                Err(e) => db_error(e),
            }
        }
        (Method::Get, ["message", id]) => match gw.store.get_message(id) {
            Ok(Some(m)) => json_response(200, serde_json::to_value(m).unwrap_or(Value::Null)),
            Ok(None) => error(404, "message not found"),
            Err(e) => db_error(e),
        },
        (Method::Delete, ["message", id]) => match gw.store.delete_message(id) {
            Ok(true) => json_response(200, json!({ "deleted": id })),
            Ok(false) => error(404, "message not found"),
            Err(e) => db_error(e),
        },
        (Method::Get, ["inbox"]) => {
            let params = query_params(&url);
            let paging = match parse_paging(&params) {
                Ok(p) => p,
                Err(e) => return error(400, &e),
            };
            let q = InboxQuery {
                phone_number: params.iter().find(|(k, _)| k == "phoneNumber").map(|(_, v)| v.trim().to_string()),
                limit: paging.limit,
                offset: paging.offset,
                from: paging.from,
                to: paging.to,
            };
            match gw.store.list_inbox(&q) {
                Ok((list, total)) => page_response(&list, total),
                Err(e) => db_error(e),
            }
        }
        (Method::Delete, ["inbox", id]) => match gw.store.delete_incoming(id) {
            Ok(true) => json_response(200, json!({ "deleted": id })),
            Ok(false) => error(404, "inbox entry not found"),
            Err(e) => db_error(e),
        },
        (Method::Get, ["webhooks"]) => match gw.store.list_webhooks() {
            Ok(list) => json_response(200, serde_json::to_value(list).unwrap_or(Value::Null)),
            Err(e) => db_error(e),
        },
        (Method::Post, ["webhooks"]) => {
            let body = match read_body(req) {
                Ok(b) => b,
                Err(e) => return error(400, e),
            };
            let v: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return error(400, &format!("invalid JSON: {e}")),
            };
            let url = v["url"].as_str().unwrap_or("");
            if !url.starts_with("http://") {
                return error(400, "url must start with http:// (TLS is not supported)");
            }
            let event = v["event"].as_str().unwrap_or("sms:received").to_string();
            let hook = Webhook { id: new_id(), url: url.to_string(), event };
            match gw.store.insert_webhook(&hook, now_ms()) {
                Ok(()) => json_response(201, serde_json::to_value(hook).unwrap_or(Value::Null)),
                Err(e) => db_error(e),
            }
        }
        (Method::Delete, ["webhooks", id]) => match gw.store.delete_webhook(id) {
            Ok(true) => json_response(200, json!({ "deleted": id })),
            Ok(false) => error(404, "webhook not found"),
            Err(e) => db_error(e),
        },
        _ => error(404, "not found"),
    }
}

/// Stores the message, then queues one send job per recipient. The row is
/// written before anything reaches Android, so a crash never loses a
/// message that the API already acknowledged.
fn enqueue(gw: &Gateway, text: String, numbers: Vec<String>) -> rusqlite::Result<Message> {
    let id = new_id();
    let msg = Message {
        id: id.clone(),
        state: State::Pending,
        text: text.clone(),
        recipients: numbers
            .iter()
            .map(|n| Recipient { phone_number: n.clone(), state: State::Pending, error: None })
            .collect(),
        created_at: now_ms(),
    };
    gw.store.insert_message(&msg)?;
    let tx = gw.tx.lock().unwrap_or_else(|p| p.into_inner());
    for (i, phone) in numbers.into_iter().enumerate() {
        let _ = tx.send(SendJob { key: format!("{id}:{i}"), phone, text: text.clone() });
    }
    alog(&format!("queued message {id}"));
    Ok(msg)
}

/// Applies a report for one recipient. `key` is "<messageId>:<index>".
fn set_recipient_state(gw: &Gateway, key: &str, state: State, err: Option<String>) {
    let Some((id, idx)) = key.split_once(':') else { return };
    let Ok(idx) = idx.parse::<usize>() else { return };
    if let Err(e) = gw.store.set_recipient_state(id, idx, state, err.as_deref(), now_ms()) {
        alog(&format!("cannot record {state:?} for {key}: {e}"));
    }
}

/// Recipients stuck before "Sent" for longer than this are marked Failed.
/// Android can hold a message indefinitely (e.g. no signal) without any report.
const SEND_TIMEOUT_MS: u64 = 5 * 60 * 1000;

fn expire_stuck(gw: &Gateway, now: u64) -> usize {
    match gw.store.expire_stuck(now, SEND_TIMEOUT_MS, "timeout: no sent report from Android") {
        Ok(changed) => changed.len(),
        Err(e) => {
            alog(&format!("watchdog: {e}"));
            0
        }
    }
}

/// Every 30 s: time out stuck recipients. Every hour: apply retention.
fn watchdog_loop() {
    let mut ticks: u64 = 0;
    loop {
        thread::sleep(Duration::from_secs(30));
        let Some(gw) = GW.get() else { continue };
        let n = expire_stuck(gw, now_ms());
        if n > 0 {
            alog(&format!("watchdog: {n} message(s) timed out"));
        }
        if ticks.is_multiple_of(120) {
            match gw.store.purge_before(now_ms().saturating_sub(RETENTION_MS)) {
                Ok((0, 0)) => {}
                Ok((m, i)) => alog(&format!("retention: deleted {m} message(s), {i} inbox entr(ies)")),
                Err(e) => alog(&format!("retention: {e}")),
            }
        }
        ticks += 1;
    }
}

// --------------------------------------------------------------- webhooks

fn post_webhook(url: &str, body: &str) -> Result<u16, String> {
    let rest = url.strip_prefix("http://").ok_or("not http")?;
    let (hostport, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let addr_str = if hostport.contains(':') { hostport.to_string() } else { format!("{hostport}:80") };
    let addr = addr_str
        .to_socket_addrs()
        .map_err(|e| e.to_string())?
        .next()
        .ok_or("cannot resolve host")?;
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).map_err(|e| e.to_string())?;
    s.set_read_timeout(Some(Duration::from_secs(10))).ok();
    s.set_write_timeout(Some(Duration::from_secs(10))).ok();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {hostport}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nUser-Agent: rust-sms-gateway\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).map_err(|e| e.to_string())?;
    let mut head = [0u8; 64];
    let n = s.read(&mut head).map_err(|e| e.to_string())?;
    let line = String::from_utf8_lossy(&head[..n]);
    line.split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| "bad response".to_string())
}

fn fire_webhooks(gw: &Gateway, event: &str, payload: Value) {
    let hooks: Vec<Webhook> = match gw.store.list_webhooks() {
        Ok(all) => all.into_iter().filter(|h| h.event == event).collect(),
        Err(e) => {
            alog(&format!("cannot load webhooks: {e}"));
            return;
        }
    };
    for hook in hooks {
        let body = json!({ "id": new_id(), "event": event, "payload": payload }).to_string();
        thread::spawn(move || match post_webhook(&hook.url, &body) {
            Ok(code) => alog(&format!("webhook {} -> {code}", hook.url)),
            Err(e) => alog(&format!("webhook {} failed: {e}", hook.url)),
        });
    }
}

// -------------------------------------------------------- sender (to Java)

fn sender_loop(vm: JavaVM, rx: mpsc::Receiver<SendJob>) {
    let mut env = match vm.attach_current_thread_permanently() {
        Ok(e) => e,
        Err(e) => {
            alog(&format!("cannot attach sender thread: {e}"));
            return;
        }
    };
    let gw = GW.get().expect("gateway initialised before sender");
    for job in rx {
        let service = gw.service.lock().unwrap_or_else(|p| p.into_inner()).clone();
        let Some(service) = service else {
            set_recipient_state(gw, &job.key, State::Failed, Some("service not running".into()));
            continue;
        };
        let result = (|| -> jni::errors::Result<()> {
            let k = env.new_string(&job.key)?;
            let p = env.new_string(&job.phone)?;
            let t = env.new_string(&job.text)?;
            env.call_method(
                service.as_obj(),
                "sendSms",
                "(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)V",
                &[JValue::Object(&k), JValue::Object(&p), JValue::Object(&t)],
            )?;
            env.delete_local_ref(k)?;
            env.delete_local_ref(p)?;
            env.delete_local_ref(t)?;
            Ok(())
        })();
        if let Err(e) = result {
            if env.exception_check().unwrap_or(false) {
                let _ = env.exception_describe();
                let _ = env.exception_clear();
            }
            set_recipient_state(gw, &job.key, State::Failed, Some(format!("JNI: {e}")));
        } else {
            set_recipient_state(gw, &job.key, State::Processed, None);
        }
    }
}

// -------------------------------------------------------------- JNI entry

fn jstr(env: &mut JNIEnv, s: &JString) -> String {
    if s.is_null() {
        return String::new();
    }
    env.get_string(s).map(Into::into).unwrap_or_default()
}

/// Starts the gateway. Returns null on success, or an error message.
/// Calling it again (service restarted in the same process) only refreshes
/// the service reference and credentials.
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeStart<'l>(
    mut env: JNIEnv<'l>,
    this: JObject<'l>,
    port: jint,
    user: JString<'l>,
    pass: JString<'l>,
    db_path: JString<'l>,
) -> jstring {
    let user = jstr(&mut env, &user);
    let pass = jstr(&mut env, &pass);
    let db_path = PathBuf::from(jstr(&mut env, &db_path));
    let auth = format!("Basic {}", base64(format!("{user}:{pass}").as_bytes()));
    let service = match env.new_global_ref(&this) {
        Ok(g) => g,
        Err(e) => return env.new_string(format!("global ref: {e}")).map(|s| s.into_raw()).unwrap_or(std::ptr::null_mut()),
    };

    if let Some(gw) = GW.get() {
        *gw.service.lock().unwrap_or_else(|p| p.into_inner()) = Some(service);
        *gw.auth_header.lock().unwrap_or_else(|p| p.into_inner()) = auth;
        alog("gateway already running; service reference refreshed");
        return std::ptr::null_mut();
    }

    let server = match Server::http(("0.0.0.0", port as u16)) {
        Ok(s) => s,
        Err(e) => {
            let msg = format!("cannot bind port {port}: {e}");
            alog(&msg);
            return env.new_string(msg).map(|s| s.into_raw()).unwrap_or(std::ptr::null_mut());
        }
    };
    let vm = match env.get_java_vm() {
        Ok(vm) => vm,
        Err(e) => return env.new_string(format!("vm: {e}")).map(|s| s.into_raw()).unwrap_or(std::ptr::null_mut()),
    };

    let store = match Store::open(&db_path) {
        Ok(s) => s,
        Err(e) => {
            let msg = format!("cannot open database {}: {e}", db_path.display());
            alog(&msg);
            return env.new_string(msg).map(|s| s.into_raw()).unwrap_or(std::ptr::null_mut());
        }
    };
    // Recipients still Pending were never handed to Android before the app
    // stopped. Fail them rather than resend, so nothing is sent twice.
    match store.fail_interrupted(now_ms(), "interrupted: gateway restarted before sending") {
        Ok(v) if !v.is_empty() => alog(&format!("marked {} interrupted message(s) as failed", v.len())),
        Ok(_) => {}
        Err(e) => alog(&format!("cannot check interrupted messages: {e}")),
    }

    let (tx, rx) = mpsc::channel();
    let _ = GW.set(Gateway {
        auth_header: Mutex::new(auth),
        store,
        tx: Mutex::new(tx),
        service: Mutex::new(Some(service)),
        started_at: now_ms(),
    });

    thread::Builder::new()
        .name("smsgw-sender".into())
        .spawn(move || sender_loop(vm, rx))
        .ok();
    thread::Builder::new().name("smsgw-watchdog".into()).spawn(watchdog_loop).ok();
    thread::Builder::new()
        .name("smsgw-http".into())
        .spawn(move || {
            let gw = GW.get().unwrap();
            for mut req in server.incoming_requests() {
                let resp = handle(gw, &mut req);
                let _ = req.respond(resp);
            }
        })
        .ok();

    alog(&format!("HTTP API listening on 0.0.0.0:{port}, database {}", db_path.display()));
    std::ptr::null_mut()
}

/// Called by the Java shell when the service is destroyed.
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeStop<'l>(_env: JNIEnv<'l>, _class: JClass<'l>) {
    if let Some(gw) = GW.get() {
        *gw.service.lock().unwrap_or_else(|p| p.into_inner()) = None;
        alog("service detached");
    }
}

/// Sent/delivered report for one recipient. `key` is "<messageId>:<index>".
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeOnSmsStatus<'l>(
    mut env: JNIEnv<'l>,
    _class: JClass<'l>,
    key: JString<'l>,
    state: JString<'l>,
    err: JString<'l>,
) {
    let key = jstr(&mut env, &key);
    let state_s = jstr(&mut env, &state);
    let err = jstr(&mut env, &err);
    let (Some(gw), Some(state)) = (GW.get(), State::parse(&state_s)) else { return };
    alog(&format!("status {key} -> {state_s} {err}"));
    set_recipient_state(gw, &key, state, if err.is_empty() { None } else { Some(err) });
}

/// Incoming SMS (multipart already joined by the Java side).
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeOnSmsReceived<'l>(
    mut env: JNIEnv<'l>,
    _class: JClass<'l>,
    from: JString<'l>,
    body: JString<'l>,
    ts: jlong,
) {
    let from = jstr(&mut env, &from);
    let body = jstr(&mut env, &body);
    let Some(gw) = GW.get() else { return };
    let incoming = Incoming { id: new_id(), phone_number: from, message: body, received_at: ts as u64 };
    alog(&format!("received SMS {} from {}", incoming.id, incoming.phone_number));
    if let Err(e) = gw.store.insert_incoming(&incoming) {
        // Still forwarded to webhooks below, so it is not lost entirely.
        alog(&format!("cannot store SMS {}: {e}", incoming.id));
    }
    fire_webhooks(
        gw,
        "sms:received",
        json!({
            "messageId": incoming.id,
            "phoneNumber": incoming.phone_number,
            "message": incoming.message,
            "receivedAt": incoming.received_at,
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recipient(state: State) -> Recipient {
        Recipient { phone_number: "+84000000000".into(), state, error: None }
    }

    fn message(id: &str, created_at: u64, states: &[State]) -> Message {
        let mut m = Message {
            id: id.into(),
            state: State::Pending,
            text: "hello".into(),
            recipients: states.iter().map(|s| recipient(*s)).collect(),
            created_at,
        };
        m.recompute_state();
        m
    }

    fn incoming(id: &str, phone: &str, at: u64) -> Incoming {
        Incoming { id: id.into(), phone_number: phone.into(), message: "hi".into(), received_at: at }
    }

    fn mem_store() -> Store {
        Store::open_in_memory().unwrap()
    }

    fn temp_db(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smsgw-test-{name}-{}-{}", std::process::id(), now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("smsgw.db")
    }

    fn q(limit: u32) -> MessageQuery {
        MessageQuery { limit, ..Default::default() }
    }

    #[test]
    fn base64_matches_rfc4648() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"sms:secret"), "c21zOnNlY3JldA==");
    }

    #[test]
    fn query_string_parsing() {
        let p = query_params("/inbox?phoneNumber=%2B8412&limit=5&x&phone2=+84%zz");
        assert_eq!(p[0], ("phoneNumber".into(), "+8412".into()));
        assert_eq!(p[1], ("limit".into(), "5".into()));
        assert_eq!(p[2], ("x".into(), "".into()));
        assert_eq!(p[3], ("phone2".into(), "+84%zz".into()));
        assert!(query_params("/inbox").is_empty());

        let pg = parse_paging(&query_params("/m?limit=10&offset=20&from=1&to=2")).unwrap();
        assert_eq!((pg.limit, pg.offset, pg.from, pg.to), (10, 20, Some(1), Some(2)));
        assert_eq!(parse_paging(&[]).unwrap().limit, DEFAULT_LIMIT);
        assert!(parse_paging(&query_params("/m?limit=0")).is_err());
        assert!(parse_paging(&query_params("/m?limit=501")).is_err());
        assert!(parse_paging(&query_params("/m?from=yesterday")).is_err());
    }

    #[test]
    fn overall_state_is_slowest_live_recipient() {
        let mut m = message("x", 0, &[State::Delivered, State::Sent, State::Failed]);
        assert_eq!(m.state, State::Sent);
        m.recipients = vec![recipient(State::Failed), recipient(State::Failed)];
        m.recompute_state();
        assert_eq!(m.state, State::Failed);
    }

    #[test]
    fn messages_round_trip_newest_first_with_paging() {
        let st = mem_store();
        for i in 0..5u64 {
            st.insert_message(&message(&format!("m{i}"), 1000 + i, &[State::Pending, State::Pending])).unwrap();
        }
        let got = st.get_message("m3").unwrap().unwrap();
        assert_eq!(got.recipients.len(), 2);
        assert_eq!(got.text, "hello");
        assert!(st.get_message("nope").unwrap().is_none());

        let (page, total) = st.list_messages(&MessageQuery { limit: 2, offset: 1, ..Default::default() }).unwrap();
        assert_eq!(total, 5);
        assert_eq!(page.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["m3", "m2"]);

        let (page, total) =
            st.list_messages(&MessageQuery { from: Some(1001), to: Some(1003), limit: 50, ..Default::default() }).unwrap();
        assert_eq!(total, 3);
        assert_eq!(page.len(), 3);

        assert!(st.delete_message("m0").unwrap());
        assert!(!st.delete_message("m0").unwrap());
        assert_eq!(st.list_messages(&q(50)).unwrap().1, 4);
    }

    #[test]
    fn recipient_states_only_move_forward_and_failed_is_final() {
        let st = mem_store();
        st.insert_message(&message("m", 0, &[State::Pending, State::Pending])).unwrap();

        assert!(st.set_recipient_state("m", 0, State::Delivered, None, 1).unwrap().is_some());
        // A late "Sent" must not undo "Delivered".
        assert!(st.set_recipient_state("m", 0, State::Sent, None, 2).unwrap().is_none());
        let m = st.set_recipient_state("m", 1, State::Failed, Some("no service"), 3).unwrap().unwrap();
        assert_eq!(m.state, State::Delivered);
        assert_eq!(m.recipients[1].error.as_deref(), Some("no service"));
        // Failed is final.
        assert!(st.set_recipient_state("m", 1, State::Delivered, None, 4).unwrap().is_none());
        // Unknown message / index are ignored.
        assert!(st.set_recipient_state("zz", 0, State::Sent, None, 5).unwrap().is_none());
        assert!(st.set_recipient_state("m", 9, State::Sent, None, 5).unwrap().is_none());

        let (list, _) = st.list_messages(&MessageQuery { state: Some(State::Delivered), limit: 50, ..Default::default() }).unwrap();
        assert_eq!(list.len(), 1);
    }

    #[test]
    fn watchdog_fails_only_old_unsent_recipients() {
        let st = mem_store();
        st.insert_message(&message("old", 0, &[State::Processed, State::Sent])).unwrap();
        st.insert_message(&message("new", SEND_TIMEOUT_MS, &[State::Processed])).unwrap();

        let changed = st.expire_stuck(SEND_TIMEOUT_MS - 1, SEND_TIMEOUT_MS, "timeout").unwrap();
        assert!(changed.is_empty());
        let changed = st.expire_stuck(SEND_TIMEOUT_MS + 1, SEND_TIMEOUT_MS, "timeout").unwrap();
        assert_eq!(changed.len(), 1);
        let old = st.get_message("old").unwrap().unwrap();
        assert_eq!(old.recipients[0].state, State::Failed);
        assert_eq!(old.recipients[0].error.as_deref(), Some("timeout"));
        assert_eq!(old.recipients[1].state, State::Sent);
        assert_eq!(old.state, State::Sent);
        assert_eq!(st.get_message("new").unwrap().unwrap().state, State::Processed);
    }

    #[test]
    fn restart_fails_pending_but_never_touches_processed() {
        let st = mem_store();
        st.insert_message(&message("a", 0, &[State::Pending, State::Processed, State::Delivered])).unwrap();
        st.insert_message(&message("b", 0, &[State::Sent])).unwrap();
        let changed = st.fail_interrupted(10, "interrupted").unwrap();
        assert_eq!(changed.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["a"]);
        let a = st.get_message("a").unwrap().unwrap();
        let states: Vec<State> = a.recipients.iter().map(|r| r.state).collect();
        assert_eq!(states, [State::Failed, State::Processed, State::Delivered]);
        assert_eq!(st.get_message("b").unwrap().unwrap().state, State::Sent);
    }

    #[test]
    fn inbox_filters_paging_and_delete() {
        let st = mem_store();
        st.insert_incoming(&incoming("i1", "+841", 100)).unwrap();
        st.insert_incoming(&incoming("i2", "+842", 200)).unwrap();
        st.insert_incoming(&incoming("i3", "+841", 300)).unwrap();

        let all = InboxQuery { limit: 50, ..Default::default() };
        let (list, total) = st.list_inbox(&all).unwrap();
        assert_eq!(total, 3);
        assert_eq!(list[0].id, "i3");

        let by_phone = InboxQuery { phone_number: Some("+841".into()), limit: 50, ..Default::default() };
        assert_eq!(st.list_inbox(&by_phone).unwrap().1, 2);

        let range = InboxQuery { from: Some(150), to: Some(300), limit: 1, ..Default::default() };
        let (list, total) = st.list_inbox(&range).unwrap();
        assert_eq!((list.len(), total), (1, 2));

        assert!(st.delete_incoming("i2").unwrap());
        assert_eq!(st.list_inbox(&all).unwrap().1, 2);
    }

    #[test]
    fn retention_deletes_old_rows_and_their_recipients() {
        let st = mem_store();
        st.insert_message(&message("old", 10, &[State::Delivered])).unwrap();
        st.insert_message(&message("new", 1000, &[State::Delivered])).unwrap();
        st.insert_incoming(&incoming("i-old", "+841", 10)).unwrap();
        st.insert_incoming(&incoming("i-new", "+841", 1000)).unwrap();
        assert_eq!(st.purge_before(500).unwrap(), (1, 1));
        assert!(st.get_message("old").unwrap().is_none());
        assert!(st.get_message("new").unwrap().is_some());
        // Recipients went with their message (ON DELETE CASCADE).
        assert!(st.set_recipient_state("old", 0, State::Failed, None, 1).unwrap().is_none());
    }

    #[test]
    fn data_survives_reopening_the_file() {
        let path = temp_db("reopen");
        {
            let st = Store::open(&path).unwrap();
            st.insert_message(&message("m", 1, &[State::Pending])).unwrap();
            st.set_recipient_state("m", 0, State::Sent, None, 2).unwrap();
            st.insert_incoming(&incoming("i", "+841", 3)).unwrap();
            st.insert_webhook(&Webhook { id: "w".into(), url: "http://x/".into(), event: "sms:received".into() }, 4)
                .unwrap();
        }
        let st = Store::open(&path).unwrap();
        assert_eq!(st.get_message("m").unwrap().unwrap().state, State::Sent);
        assert_eq!(st.list_inbox(&InboxQuery { limit: 50, ..Default::default() }).unwrap().1, 1);
        assert_eq!(st.list_webhooks().unwrap().len(), 1);
        assert!(st.delete_webhook("w").unwrap());
        assert!(st.list_webhooks().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn corrupt_database_is_moved_aside_and_recreated() {
        let path = temp_db("corrupt");
        std::fs::write(&path, b"this is definitely not an sqlite database, just garbage bytes......").unwrap();
        let st = Store::open(&path).unwrap();
        st.insert_incoming(&incoming("i", "+841", 1)).unwrap();
        let dir = path.parent().unwrap();
        let aside = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().contains("corrupt-"));
        assert!(aside, "the bad file should be kept for inspection");
        drop(st);
        let _ = std::fs::remove_dir_all(dir);
    }
}
