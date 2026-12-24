//! Rust core of the SMS gateway.
//!
//! Owns the HTTP API, the message queue/state, the inbox, captured app
//! notifications and signed, retried webhooks. The Java shell only does
//! what needs the Android framework: SmsManager for sending, broadcast
//! receivers for sent/delivered reports and incoming SMS, and a
//! NotificationListenerService for allowlisted apps (e.g. banking apps).

mod store;

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::path::PathBuf;
use std::sync::{mpsc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jni::objects::{GlobalRef, JClass, JObject, JString, JValue};
use hmac::{Hmac, Mac};
use jni::sys::{jboolean, jint, jlong, jstring, JNI_FALSE, JNI_TRUE};
use jni::{JNIEnv, JavaVM};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use tiny_http::{Header, Method, Request, Response, Server};

use store::{InboxQuery, MessageQuery, NotifQuery, Store};

const MAX_BODY: usize = 64 * 1024;
/// Messages and inbox entries older than this are deleted.
const RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;
/// Page size limits for GET /message and GET /inbox.
const DEFAULT_LIMIT: u32 = 50;
const MAX_LIMIT: u32 = 500;
/// Webhook retries: first after 10 s, doubling, at most this many attempts
/// in all (the last one about 11 hours after the event).
const WEBHOOK_MAX_ATTEMPTS: u32 = 13;
const WEBHOOK_FIRST_RETRY_MS: u64 = 10_000;
/// Events a webhook can subscribe to.
const EVENTS: &[&str] = &["sms:received", "notification:received"];
/// Settings key for the notification allowlist (JSON array of packages).
const SETTING_NOTIFICATION_APPS: &str = "notificationApps";
/// Default allowlist: common Vietnamese banking apps. Package names are the
/// best known ones; check yours with `adb shell pm list packages` and
/// change the list with PUT /settings.
const DEFAULT_NOTIFICATION_APPS: &[&str] = &[
    "com.mbmobile",                  // MB Bank
    "com.VCB",                       // Vietcombank
    "vn.com.techcombank.bb.app",     // Techcombank
    "com.vnpay.bidv",                // BIDV SmartBanking
    "com.vietinbank.ipay",           // VietinBank iPay
    "mobile.acb.com.vn",             // ACB ONE
    "com.tpb.mb.gprsandroid",        // TPBank Mobile
    "com.vnpay.vpbankonline",        // VPBank NEO
    "xyz.be.cake",                   // Cake by VPBank
    "com.vib.myvib2",                // MyVIB
];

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
    /// HMAC-SHA256 key for the X-Signature header.
    secret: String,
}

/// A notification captured from an allowlisted app.
#[derive(Serialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Notif {
    id: String,
    package: String,
    title: String,
    text: String,
    posted_at: u64,
    received_at: u64,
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
    /// Packages whose notifications are captured (cached from settings).
    notif_apps: Mutex<Vec<String>>,
    /// Wakes the webhook delivery thread when something is queued.
    outbox_wake: Mutex<mpsc::Sender<()>>,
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
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// 24 random bytes as hex: webhook signing secrets.
fn new_secret() -> String {
    let mut b = [0u8; 24];
    if getrandom::getrandom(&mut b).is_err() {
        // No OS randomness is not expected on Android; fall back to
        // something unique rather than an empty (useless) secret.
        let seed = format!("{}{}", now_ms(), COUNTER.fetch_add(1, Ordering::Relaxed));
        return hex(&<Sha256 as sha2::Digest>::digest(seed.as_bytes()));
    }
    hex(&b)
}

/// X-Signature: hex(HMAC-SHA256(secret, body + timestamp)), the same
/// scheme as capcom6/android-sms-gateway.
fn sign(secret: &str, body: &str, timestamp: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes any key length");
    mac.update(body.as_bytes());
    mac.update(timestamp.as_bytes());
    hex(&mac.finalize().into_bytes())
}

/// Delay before retry number `attempts` (1-based count of failures so far).
fn retry_delay_ms(attempts: u32) -> u64 {
    WEBHOOK_FIRST_RETRY_MS.saturating_mul(1u64 << attempts.saturating_sub(1).min(20))
}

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
            if !EVENTS.contains(&event.as_str()) {
                return error(400, &format!("event must be one of: {}", EVENTS.join(", ")));
            }
            let hook = Webhook { id: new_id(), url: url.to_string(), event, secret: new_secret() };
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
        (Method::Get, ["notifications"]) => {
            let params = query_params(&url);
            let paging = match parse_paging(&params) {
                Ok(p) => p,
                Err(e) => return error(400, &e),
            };
            let q = NotifQuery {
                package: params.iter().find(|(k, _)| k == "package").map(|(_, v)| v.trim().to_string()),
                limit: paging.limit,
                offset: paging.offset,
                from: paging.from,
                to: paging.to,
            };
            match gw.store.list_notifications(&q) {
                Ok((list, total)) => page_response(&list, total),
                Err(e) => db_error(e),
            }
        }
        (Method::Delete, ["notifications", id]) => match gw.store.delete_notification(id) {
            Ok(true) => json_response(200, json!({ "deleted": id })),
            Ok(false) => error(404, "notification not found"),
            Err(e) => db_error(e),
        },
        (Method::Get, ["settings"]) => settings_response(gw),
        (Method::Put | Method::Patch, ["settings"]) => {
            let body = match read_body(req) {
                Ok(b) => b,
                Err(e) => return error(400, e),
            };
            let v: Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return error(400, &format!("invalid JSON: {e}")),
            };
            if let Some(apps) = v.get("notificationApps") {
                let apps = match parse_packages(apps) {
                    Ok(a) => a,
                    Err(e) => return error(400, &e),
                };
                if let Err(e) = set_notification_apps(gw, apps) {
                    return db_error(e);
                }
            }
            settings_response(gw)
        }
        _ => error(404, "not found"),
    }
}

fn settings_response(gw: &Gateway) -> Resp {
    let apps = gw.notif_apps.lock().unwrap_or_else(|p| p.into_inner()).clone();
    json_response(200, json!({ "notificationApps": apps }))
}

/// A JSON array of Android package names, trimmed, deduplicated.
fn parse_packages(v: &Value) -> Result<Vec<String>, String> {
    let arr = v.as_array().ok_or("notificationApps must be an array of package names")?;
    if arr.len() > 100 {
        return Err("notificationApps: at most 100 packages".into());
    }
    let mut out: Vec<String> = Vec::new();
    for item in arr {
        let p = item.as_str().ok_or("notificationApps must contain strings")?.trim();
        let ok = !p.is_empty()
            && p.len() <= 255
            && p.contains('.')
            && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_');
        if !ok {
            return Err(format!("invalid package name: {p}"));
        }
        if !out.iter().any(|x| x == p) {
            out.push(p.to_string());
        }
    }
    Ok(out)
}

fn load_notification_apps(store: &Store) -> Vec<String> {
    match store.get_setting(SETTING_NOTIFICATION_APPS) {
        Ok(Some(json)) => serde_json::from_str(&json).unwrap_or_default(),
        Ok(None) => DEFAULT_NOTIFICATION_APPS.iter().map(|s| s.to_string()).collect(),
        Err(e) => {
            alog(&format!("cannot load notification allowlist: {e}"));
            DEFAULT_NOTIFICATION_APPS.iter().map(|s| s.to_string()).collect()
        }
    }
}

fn set_notification_apps(gw: &Gateway, apps: Vec<String>) -> rusqlite::Result<()> {
    gw.store.set_setting(SETTING_NOTIFICATION_APPS, &Value::from(apps.clone()).to_string())?;
    *gw.notif_apps.lock().unwrap_or_else(|p| p.into_inner()) = apps;
    Ok(())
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
                Ok((0, 0, 0)) => {}
                Ok((m, i, n)) => alog(&format!(
                    "retention: deleted {m} message(s), {i} inbox entr(ies), {n} notification(s)"
                )),
                Err(e) => alog(&format!("retention: {e}")),
            }
        }
        ticks += 1;
    }
}

// --------------------------------------------------------------- webhooks

fn post_webhook(url: &str, body: &str, extra_headers: &str) -> Result<u16, String> {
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
        "POST {path} HTTP/1.1\r\nHost: {hostport}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\nUser-Agent: rust-sms-gateway\r\n{extra_headers}\r\n{body}",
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

/// Queues one signed delivery per webhook subscribed to `event`. The
/// outbox lives in SQLite, so a delivery survives a restart and is retried
/// with backoff while the receiver is down. Every webhook gets the same
/// event id, which receivers can use to drop duplicates.
fn fire_webhooks(gw: &Gateway, event: &str, payload: Value) {
    let hooks: Vec<Webhook> = match gw.store.list_webhooks() {
        Ok(all) => all.into_iter().filter(|h| h.event == event).collect(),
        Err(e) => {
            alog(&format!("cannot load webhooks: {e}"));
            return;
        }
    };
    if hooks.is_empty() {
        return;
    }
    let body = json!({ "id": new_id(), "event": event, "payload": payload }).to_string();
    let now = now_ms();
    for hook in hooks {
        if let Err(e) = gw.store.insert_delivery(&new_id(), &hook.id, &body, now) {
            alog(&format!("cannot queue webhook {}: {e}", hook.id));
        }
    }
    let _ = gw.outbox_wake.lock().unwrap_or_else(|p| p.into_inner()).send(());
}

/// Delivers queued webhooks, one at a time. A 2xx answer removes the
/// delivery; anything else is retried after 10 s, 20 s, 40 s, ...
fn outbox_loop(wake: mpsc::Receiver<()>) {
    loop {
        // Woken right away when something is queued; otherwise poll for
        // retries that have come due.
        let _ = wake.recv_timeout(Duration::from_secs(5));
        while wake.try_recv().is_ok() {}
        let Some(gw) = GW.get() else { continue };
        let now = now_ms();
        let due = match gw.store.take_due_deliveries(now, now + 60_000, 20) {
            Ok(d) => d,
            Err(e) => {
                alog(&format!("outbox: {e}"));
                continue;
            }
        };
        for d in due {
            deliver(gw, &d);
        }
    }
}

fn deliver(gw: &Gateway, d: &store::Delivery) {
    let ts = (now_ms() / 1000).to_string();
    let headers = format!("X-Timestamp: {ts}\r\nX-Signature: {}\r\n", sign(&d.secret, &d.body, &ts));
    let result = match post_webhook(&d.url, &d.body, &headers) {
        Ok(code) if (200..300).contains(&code) => Ok(code),
        Ok(code) => Err(format!("HTTP {code}")),
        Err(e) => Err(e),
    };
    match result {
        Ok(code) => {
            alog(&format!("webhook {} -> {code}", d.url));
            if let Err(e) = gw.store.delete_delivery(&d.id) {
                alog(&format!("outbox: {e}"));
            }
        }
        Err(err) => {
            let attempts = d.attempts + 1;
            if attempts >= WEBHOOK_MAX_ATTEMPTS {
                alog(&format!("webhook {} failed ({err}); giving up after {attempts} attempts", d.url));
                let _ = gw.store.delete_delivery(&d.id);
            } else {
                let delay = retry_delay_ms(attempts);
                alog(&format!("webhook {} failed ({err}); retry {attempts} in {} s", d.url, delay / 1000));
                let _ = gw.store.reschedule_delivery(&d.id, attempts, now_ms() + delay, &err);
            }
        }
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
    let (wake_tx, wake_rx) = mpsc::channel();
    let notif_apps = load_notification_apps(&store);
    let _ = GW.set(Gateway {
        auth_header: Mutex::new(auth),
        store,
        tx: Mutex::new(tx),
        service: Mutex::new(Some(service)),
        started_at: now_ms(),
        notif_apps: Mutex::new(notif_apps),
        outbox_wake: Mutex::new(wake_tx),
    });

    thread::Builder::new()
        .name("smsgw-sender".into())
        .spawn(move || sender_loop(vm, rx))
        .ok();
    thread::Builder::new().name("smsgw-watchdog".into()).spawn(watchdog_loop).ok();
    thread::Builder::new()
        .name("smsgw-outbox".into())
        .spawn(move || outbox_loop(wake_rx))
        .ok();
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

/// The notification allowlist, one package per line, for the Java
/// listener to filter with before anything crosses into Rust. Null while
/// the gateway is not started.
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeNotificationApps<'l>(
    env: JNIEnv<'l>,
    _class: JClass<'l>,
) -> jstring {
    let Some(gw) = GW.get() else { return std::ptr::null_mut() };
    let apps = gw.notif_apps.lock().unwrap_or_else(|p| p.into_inner()).join("\n");
    env.new_string(apps).map(|s| s.into_raw()).unwrap_or(std::ptr::null_mut())
}

/// A notification from an allowlisted app. Returns false only when the
/// gateway is not started yet, so the caller can keep it for later.
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeOnNotification<'l>(
    mut env: JNIEnv<'l>,
    _class: JClass<'l>,
    package: JString<'l>,
    title: JString<'l>,
    text: JString<'l>,
    posted_at: jlong,
) -> jboolean {
    let package = jstr(&mut env, &package);
    let title = jstr(&mut env, &title);
    let text = jstr(&mut env, &text);
    let Some(gw) = GW.get() else { return JNI_FALSE };
    on_notification(gw, package, title, text, posted_at as u64);
    JNI_TRUE
}

/// Stores and forwards one notification. Never logs its text: it can hold
/// account numbers, names and balances.
fn on_notification(gw: &Gateway, package: String, title: String, text: String, posted_at: u64) -> Option<Notif> {
    let allowed = gw.notif_apps.lock().unwrap_or_else(|p| p.into_inner()).contains(&package);
    if !allowed {
        return None;
    }
    let n = Notif { id: new_id(), package, title, text, posted_at, received_at: now_ms() };
    alog(&format!("notification {} from {}", n.id, n.package));
    if let Err(e) = gw.store.insert_notification(&n) {
        alog(&format!("cannot store notification {}: {e}", n.id));
    }
    fire_webhooks(
        gw,
        "notification:received",
        json!({
            "notificationId": n.id,
            "package": n.package,
            "title": n.title,
            "text": n.text,
            "postedAt": n.posted_at,
            "receivedAt": n.received_at,
        }),
    );
    Some(n)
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

    fn hook(id: &str, event: &str) -> Webhook {
        Webhook { id: id.into(), url: "http://127.0.0.1:9/".into(), event: event.into(), secret: "s3cret".into() }
    }

    fn test_gateway(apps: &[&str]) -> (Gateway, mpsc::Receiver<()>) {
        let (tx, _rx) = mpsc::channel();
        let (wake_tx, wake_rx) = mpsc::channel();
        let gw = Gateway {
            auth_header: Mutex::new(String::new()),
            store: mem_store(),
            tx: Mutex::new(tx),
            service: Mutex::new(None),
            started_at: 0,
            notif_apps: Mutex::new(apps.iter().map(|s| s.to_string()).collect()),
            outbox_wake: Mutex::new(wake_tx),
        };
        (gw, wake_rx)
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
        assert_eq!(st.purge_before(500).unwrap(), (1, 1, 0));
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
            st.insert_webhook(&hook("w", "sms:received"), 4).unwrap();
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

    #[test]
    fn signature_is_hmac_sha256_of_body_then_timestamp() {
        // RFC 4231-style known answer, split across body and timestamp.
        assert_eq!(
            sign("key", "The quick brown fox jumps over the ", "lazy dog"),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
        let a = new_secret();
        assert_eq!(a.len(), 48);
        assert_ne!(a, new_secret());
    }

    #[test]
    fn retries_start_at_ten_seconds_and_double() {
        assert_eq!(retry_delay_ms(1), 10_000);
        assert_eq!(retry_delay_ms(2), 20_000);
        assert_eq!(retry_delay_ms(4), 80_000);
        let total: u64 = (1..WEBHOOK_MAX_ATTEMPTS).map(retry_delay_ms).sum();
        assert!(total < 24 * 3600 * 1000, "all retries finish within a day");
    }

    #[test]
    fn package_lists_are_validated_and_deduplicated() {
        assert_eq!(parse_packages(&json!(["com.mbmobile", " com.mbmobile ", "xyz.be.cake"])).unwrap(), vec![
            "com.mbmobile".to_string(),
            "xyz.be.cake".to_string()
        ]);
        assert!(parse_packages(&json!("com.mbmobile")).is_err());
        assert!(parse_packages(&json!(["nodot"])).is_err());
        assert!(parse_packages(&json!(["com.x; DROP TABLE"])).is_err());
        assert_eq!(parse_packages(&json!([])).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn v1_database_is_migrated_and_old_webhooks_get_a_secret() {
        let path = temp_db("migrate");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(store::V1_SCHEMA_FOR_TESTS).unwrap();
            conn.execute(
                "INSERT INTO webhooks (id, url, event, created_at) VALUES ('old', 'http://x/', 'sms:received', 1)",
                [],
            )
            .unwrap();
            conn.execute("INSERT INTO inbox VALUES ('i', '+841', 'hi', 5)", []).unwrap();
        }
        let st = Store::open(&path).unwrap();
        let hooks = st.list_webhooks().unwrap();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0].secret.len(), 48, "pre-v2 webhook got a secret");
        assert_eq!(st.list_inbox(&InboxQuery { limit: 50, ..Default::default() }).unwrap().1, 1, "data kept");
        st.insert_delivery("d", "old", "{}", 1).unwrap();
        drop(st);
        // Reopening a v2 file is a no-op and keeps the same secret.
        let st = Store::open(&path).unwrap();
        assert_eq!(st.list_webhooks().unwrap()[0].secret, hooks[0].secret);
        assert_eq!(st.count_deliveries().unwrap(), 1);
        let v: i32 = rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 2);
        drop(st);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn outbox_leases_reschedules_and_cascades() {
        let st = mem_store();
        st.insert_webhook(&hook("w", "sms:received"), 1).unwrap();
        st.insert_delivery("d1", "w", "{\"a\":1}", 100).unwrap();
        st.insert_delivery("d2", "w", "{}", 500).unwrap();
        let due = st.take_due_deliveries(200, 60_200, 20).unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!((due[0].id.as_str(), due[0].secret.as_str()), ("d1", "s3cret"));
        // Leased: not handed out again while its POST is in flight.
        assert!(st.take_due_deliveries(300, 60_300, 20).unwrap().is_empty());
        st.reschedule_delivery("d1", 1, 10_300, "HTTP 500").unwrap();
        let due = st.take_due_deliveries(10_300, 70_300, 20).unwrap();
        assert_eq!(due.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(), vec!["d2", "d1"]);
        assert_eq!(due.iter().find(|d| d.id == "d1").unwrap().attempts, 1);
        st.delete_delivery("d1").unwrap();
        assert_eq!(st.count_deliveries().unwrap(), 1);
        // Deleting a webhook drops its pending deliveries.
        st.delete_webhook("w").unwrap();
        assert_eq!(st.count_deliveries().unwrap(), 0);
    }

    #[test]
    fn only_allowlisted_notifications_are_stored_and_queued() {
        let (gw, wake) = test_gateway(&["com.mbmobile"]);
        gw.store.insert_webhook(&hook("w", "notification:received"), 1).unwrap();
        gw.store.insert_webhook(&hook("s", "sms:received"), 1).unwrap();
        assert!(on_notification(&gw, "com.chat.app".into(), "Mom".into(), "private".into(), 10).is_none());
        let n = on_notification(&gw, "com.mbmobile".into(), "Bank".into(), "+2,000VND".into(), 20).unwrap();
        let (list, total) = gw.store.list_notifications(&NotifQuery { limit: 50, ..Default::default() }).unwrap();
        assert_eq!(total, 1);
        assert_eq!(list[0], n);
        // One delivery, to the notification webhook only, and the worker was woken.
        assert_eq!(gw.store.count_deliveries().unwrap(), 1);
        assert!(wake.try_recv().is_ok());
        let body = &gw.store.take_due_deliveries(u64::MAX / 2, u64::MAX / 2, 20).unwrap()[0].body;
        let v: Value = serde_json::from_str(body).unwrap();
        assert_eq!(v["event"], "notification:received");
        assert_eq!(v["payload"]["package"], "com.mbmobile");
    }

    #[test]
    fn notifications_filter_page_delete_and_expire() {
        let st = mem_store();
        let mk = |id: &str, pkg: &str, at: u64| Notif {
            id: id.into(),
            package: pkg.into(),
            title: "t".into(),
            text: "x".into(),
            posted_at: at,
            received_at: at,
        };
        st.insert_notification(&mk("a", "com.mbmobile", 10)).unwrap();
        st.insert_notification(&mk("b", "xyz.be.cake", 20)).unwrap();
        st.insert_notification(&mk("c", "com.mbmobile", 30)).unwrap();
        let q = |pkg: Option<&str>| NotifQuery { package: pkg.map(Into::into), limit: 50, ..Default::default() };
        let (list, total) = st.list_notifications(&q(Some("com.mbmobile"))).unwrap();
        assert_eq!(total, 2);
        assert_eq!(list.iter().map(|n| n.id.as_str()).collect::<Vec<_>>(), vec!["c", "a"]);
        assert!(st.delete_notification("c").unwrap());
        assert!(!st.delete_notification("c").unwrap());
        assert_eq!(st.purge_before(15).unwrap(), (0, 0, 1));
        assert_eq!(st.list_notifications(&q(None)).unwrap().1, 1);
    }

    #[test]
    fn settings_round_trip_with_defaults() {
        let (gw, _wake) = test_gateway(&[]);
        assert_eq!(load_notification_apps(&gw.store).len(), DEFAULT_NOTIFICATION_APPS.len());
        set_notification_apps(&gw, vec!["com.android.shell".into()]).unwrap();
        assert_eq!(load_notification_apps(&gw.store), vec!["com.android.shell".to_string()]);
        set_notification_apps(&gw, vec![]).unwrap();
        assert!(load_notification_apps(&gw.store).is_empty(), "an empty list is kept, not reset to defaults");
    }
}
