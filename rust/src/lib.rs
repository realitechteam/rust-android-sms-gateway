//! Rust core of the SMS gateway.
//!
//! Owns the HTTP API, the message queue/state, the inbox and webhooks.
//! The Java shell (GatewayService) only does what needs the Android
//! framework: SmsManager for sending, and broadcast receivers for
//! sent/delivered reports and incoming SMS.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jni::objects::{GlobalRef, JClass, JObject, JString, JValue};
use jni::sys::{jint, jlong, jstring};
use jni::{JNIEnv, JavaVM};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tiny_http::{Header, Method, Request, Response, Server};

const MAX_BODY: usize = 64 * 1024;
const MAX_MESSAGES: usize = 500;
const MAX_INBOX: usize = 200;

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
    fn parse(s: &str) -> Option<State> {
        Some(match s {
            "Processed" => State::Processed,
            "Sent" => State::Sent,
            "Delivered" => State::Delivered,
            "Failed" => State::Failed,
            _ => return None,
        })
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
    messages: Mutex<(HashMap<String, Message>, VecDeque<String>)>,
    inbox: Mutex<VecDeque<Incoming>>,
    webhooks: Mutex<Vec<Webhook>>,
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

fn json_response(status: u16, body: Value) -> Response<std::io::Cursor<Vec<u8>>> {
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    Response::from_data(body.to_string().into_bytes())
        .with_status_code(status)
        .with_header(header)
}

fn error(status: u16, msg: &str) -> Response<std::io::Cursor<Vec<u8>>> {
    json_response(status, json!({ "message": msg }))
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

fn handle(gw: &Gateway, req: &mut Request) -> Response<std::io::Cursor<Vec<u8>>> {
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
        .map(|h| ct_eq(h.value.as_str(), &gw.auth_header.lock().unwrap()))
        .unwrap_or(false);
    if !authorized {
        let www = Header::from_bytes("WWW-Authenticate", "Basic realm=\"sms-gateway\"").unwrap();
        return error(401, "unauthorized").with_header(www);
    }

    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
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
                let ok = !p.is_empty()
                    && p.len() <= 20
                    && p.chars().enumerate().all(|(i, c)| c.is_ascii_digit() || (i == 0 && c == '+'));
                if !ok {
                    return error(400, &format!("invalid phone number: {p}"));
                }
                numbers.push(p.to_string());
            }
            let msg = enqueue(gw, text, numbers);
            json_response(202, serde_json::to_value(msg).unwrap())
        }
        (Method::Get, ["message"]) => {
            let guard = gw.messages.lock().unwrap();
            let list: Vec<&Message> = guard.1.iter().rev().take(50).filter_map(|id| guard.0.get(id)).collect();
            json_response(200, serde_json::to_value(list).unwrap())
        }
        (Method::Get, ["message", id]) => match gw.messages.lock().unwrap().0.get(*id) {
            Some(m) => json_response(200, serde_json::to_value(m).unwrap()),
            None => error(404, "message not found"),
        },
        (Method::Get, ["inbox"]) => {
            let inbox = gw.inbox.lock().unwrap();
            let list: Vec<&Incoming> = inbox.iter().rev().collect();
            json_response(200, serde_json::to_value(list).unwrap())
        }
        (Method::Get, ["webhooks"]) => {
            json_response(200, serde_json::to_value(&*gw.webhooks.lock().unwrap()).unwrap())
        }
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
            gw.webhooks.lock().unwrap().push(hook.clone());
            json_response(201, serde_json::to_value(hook).unwrap())
        }
        (Method::Delete, ["webhooks", id]) => {
            let mut hooks = gw.webhooks.lock().unwrap();
            let before = hooks.len();
            hooks.retain(|h| h.id != *id);
            if hooks.len() == before {
                error(404, "webhook not found")
            } else {
                json_response(200, json!({ "deleted": id }))
            }
        }
        _ => error(404, "not found"),
    }
}

fn enqueue(gw: &Gateway, text: String, numbers: Vec<String>) -> Message {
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
    {
        let mut guard = gw.messages.lock().unwrap();
        guard.0.insert(id.clone(), msg.clone());
        guard.1.push_back(id.clone());
        while guard.1.len() > MAX_MESSAGES {
            if let Some(old) = guard.1.pop_front() {
                guard.0.remove(&old);
            }
        }
    }
    let tx = gw.tx.lock().unwrap();
    for (i, phone) in numbers.into_iter().enumerate() {
        let _ = tx.send(SendJob { key: format!("{id}:{i}"), phone, text: text.clone() });
    }
    alog(&format!("queued message {id}"));
    msg
}

fn set_recipient_state(gw: &Gateway, key: &str, state: State, err: Option<String>) {
    let Some((id, idx)) = key.split_once(':') else { return };
    let Ok(idx) = idx.parse::<usize>() else { return };
    let mut guard = gw.messages.lock().unwrap();
    if let Some(msg) = guard.0.get_mut(id) {
        if let Some(r) = msg.recipients.get_mut(idx) {
            // Never move backwards (a late "Sent" must not undo "Delivered"),
            // but Failed always wins.
            if r.state != State::Failed && (state == State::Failed || state.rank() > r.state.rank()) {
                r.state = state;
                r.error = err;
            }
        }
        msg.recompute_state();
    }
}

/// Recipients stuck before "Sent" for longer than this are marked Failed.
/// Android can hold a message indefinitely (e.g. no signal) without any report.
const SEND_TIMEOUT_MS: u64 = 5 * 60 * 1000;

fn expire_stuck(gw: &Gateway, now: u64) -> usize {
    let mut expired = 0;
    let mut guard = gw.messages.lock().unwrap();
    for msg in guard.0.values_mut() {
        if now.saturating_sub(msg.created_at) < SEND_TIMEOUT_MS {
            continue;
        }
        let mut changed = false;
        for r in &mut msg.recipients {
            if matches!(r.state, State::Pending | State::Processed) {
                r.state = State::Failed;
                r.error = Some("timeout: no sent report from Android".into());
                changed = true;
                expired += 1;
            }
        }
        if changed {
            msg.recompute_state();
        }
    }
    expired
}

fn watchdog_loop() {
    loop {
        thread::sleep(Duration::from_secs(30));
        if let Some(gw) = GW.get() {
            let n = expire_stuck(gw, now_ms());
            if n > 0 {
                alog(&format!("watchdog: {n} recipient(s) timed out"));
            }
        }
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
    let hooks: Vec<Webhook> = gw.webhooks.lock().unwrap().iter().filter(|h| h.event == event).cloned().collect();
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
        let service = gw.service.lock().unwrap().clone();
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
) -> jstring {
    let user = jstr(&mut env, &user);
    let pass = jstr(&mut env, &pass);
    let auth = format!("Basic {}", base64(format!("{user}:{pass}").as_bytes()));
    let service = match env.new_global_ref(&this) {
        Ok(g) => g,
        Err(e) => return env.new_string(format!("global ref: {e}")).map(|s| s.into_raw()).unwrap_or(std::ptr::null_mut()),
    };

    if let Some(gw) = GW.get() {
        *gw.service.lock().unwrap() = Some(service);
        *gw.auth_header.lock().unwrap() = auth;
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

    let (tx, rx) = mpsc::channel();
    let _ = GW.set(Gateway {
        auth_header: Mutex::new(auth),
        messages: Mutex::new((HashMap::new(), VecDeque::new())),
        inbox: Mutex::new(VecDeque::new()),
        webhooks: Mutex::new(Vec::new()),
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

    alog(&format!("HTTP API listening on 0.0.0.0:{port}"));
    std::ptr::null_mut()
}

/// Called by the Java shell when the service is destroyed.
#[no_mangle]
pub extern "system" fn Java_dev_rustsms_gateway_GatewayService_nativeStop<'l>(_env: JNIEnv<'l>, _class: JClass<'l>) {
    if let Some(gw) = GW.get() {
        *gw.service.lock().unwrap() = None;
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
    {
        let mut inbox = gw.inbox.lock().unwrap();
        inbox.push_back(incoming.clone());
        while inbox.len() > MAX_INBOX {
            inbox.pop_front();
        }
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

    #[test]
    fn base64_matches_rfc4648() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"sms:secret"), "c21zOnNlY3JldA==");
    }

    #[test]
    fn watchdog_fails_only_old_unsent_recipients() {
        let (tx, _rx) = mpsc::channel();
        let gw = Gateway {
            auth_header: Mutex::new(String::new()),
            messages: Mutex::new((HashMap::new(), VecDeque::new())),
            inbox: Mutex::new(VecDeque::new()),
            webhooks: Mutex::new(Vec::new()),
            tx: Mutex::new(tx),
            service: Mutex::new(None),
            started_at: 0,
        };
        let r = |s| Recipient { phone_number: "1".into(), state: s, error: None };
        let mk = |id: &str, created_at, recipients| Message {
            id: id.into(), state: State::Pending, text: "t".into(), recipients, created_at,
        };
        {
            let mut g = gw.messages.lock().unwrap();
            g.0.insert("old".into(), mk("old", 0, vec![r(State::Processed), r(State::Sent)]));
            g.0.insert("new".into(), mk("new", SEND_TIMEOUT_MS, vec![r(State::Processed)]));
        }
        assert_eq!(expire_stuck(&gw, SEND_TIMEOUT_MS + 1), 1);
        let g = gw.messages.lock().unwrap();
        assert_eq!(g.0["old"].recipients[0].state, State::Failed);
        assert_eq!(g.0["old"].recipients[1].state, State::Sent);
        assert_eq!(g.0["old"].state, State::Sent);
        assert_eq!(g.0["new"].recipients[0].state, State::Processed);
    }

    #[test]
    fn overall_state_is_slowest_live_recipient() {
        let r = |s| Recipient { phone_number: "1".into(), state: s, error: None };
        let mut m = Message {
            id: "x".into(),
            state: State::Pending,
            text: "t".into(),
            recipients: vec![r(State::Delivered), r(State::Sent), r(State::Failed)],
            created_at: 0,
        };
        m.recompute_state();
        assert_eq!(m.state, State::Sent);
        m.recipients = vec![r(State::Failed), r(State::Failed)];
        m.recompute_state();
        assert_eq!(m.state, State::Failed);
    }
}
