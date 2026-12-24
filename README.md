<div align="center">

# 📨 rust-android-sms-gateway

**Turn a spare Android phone into a self-hosted SMS gateway with a REST API.**
The core runs in Rust; a ~300-line Java layer covers what only the Android framework can do.

[![CI](https://github.com/realitechteam/rust-android-sms-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/realitechteam/rust-android-sms-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Rust](https://img.shields.io/badge/core-Rust-orange?logo=rust)
![Android](https://img.shields.io/badge/Android-8.0%2B-3DDC84?logo=android&logoColor=white)
![APK size](https://img.shields.io/badge/APK-~950%20KB-informational)

</div>

---

Send and receive SMS over HTTP from the phone you already own. No cloud relay, no
third-party account, no per-message fees beyond your carrier plan. Inspired by
[capcom6/android-sms-gateway](https://github.com/capcom6/android-sms-gateway), rebuilt
around a small Rust core.

```bash
curl -u sms:$PASSWORD -X POST http://192.168.1.50:8080/message \
  -H 'Content-Type: application/json' \
  -d '{"textMessage":{"text":"Your code is 482913"},"phoneNumbers":["+15551234567"]}'
```

## ✨ Features

- **REST API**: send SMS to one or many recipients, track each one through
  `Pending → Processed → Sent → Delivered` (or `Failed`, with a reason).
- **Inbound SMS**: received messages go to an inbox endpoint and to your webhooks.
- **Bank-app notifications**: optionally forwards notifications from an allowlist of
  apps (by default, common Vietnamese banking apps) as `notification:received`, so a
  shop's own phone can confirm incoming transfers. Other apps' notifications are
  dropped before they leave Java and are never stored or logged.
- **Signed, retried webhooks**: every POST carries an HMAC-SHA256 signature, and
  deliveries are queued in SQLite and retried with backoff until your server answers.
- **Persistent**: messages, the inbox and webhooks are stored in SQLite (WAL) on
  the phone, so app restarts, crashes and reboots lose nothing. Old entries are
  pruned after 30 days.
- **Long messages**: messages are split into parts and re-joined automatically.
- **Survives reboots**: direct-boot aware, so the gateway starts again after a power
  cut, before anyone unlocks the phone.
- **Fails fast and loud**: no SIM, no service or a stuck radio show up as `Failed`
  with a reason. Nothing stays `Pending` silently: a watchdog fails anything without
  a carrier report after 5 minutes.
- **Small footprint**: ~950 KB APK including a full SQLite, no Gradle and no
  AndroidX. The whole build is one shell script.
- **Capcom6-style API**: request and response shapes follow the original project,
  so many existing clients need only small changes.

## 🏗️ How it works

```mermaid
flowchart LR
    C[Your app / curl] -- HTTP + Basic auth --> R
    subgraph Phone["Android phone"]
        R["Rust core (libsmsgw.so)<br/>HTTP server · queue · state<br/>inbox · webhooks · watchdog"]
        D[("SQLite<br/>smsgw.db")]
        R <--> D
        J["Java layer<br/>foreground service<br/>SmsManager · receivers"]
        R -- JNI: sendSms --> J
        J -- JNI: status / incoming SMS --> R
    end
    J -- SMS --> N((Carrier))
    N -- SMS / delivery report --> J
    R -- webhook POST --> W[Your server]
```

Android exposes SMS only through framework APIs (`SmsManager` and broadcast
receivers), so a phone without root needs some JVM code. This project keeps that
part as small as possible. The HTTP server, request validation, message state
machine, inbox, webhooks and timeouts all live in Rust (`rust/src/lib.rs`).

| Component | Size |
|---|---|
| `libsmsgw.so` (arm64, release, LTO, stripped, SQLite bundled) | ~1.6 MB |
| APK (Rust lib + dex + manifest) | ~950 KB |
| Memory on device (PSS, mostly the Android runtime baseline) | ~21 MB |

*v0.2.0, measured on a Samsung Galaxy Z Flip4 with Android 16. SQLite accounts for
about 1.1 MB of the library: v0.1.0, which kept everything in RAM, was ~530 KB
(.so) and ~300 KB (APK).*

## 📸 Real-world test

Tested on a Samsung Galaxy Z Flip4 with a Vietnamese prepaid **eSIM** (Wintel, an
MVNO on the VinaPhone LTE network), reached from a laptop over Tailscale.

<table>
<tr>
<td align="center" width="50%"><img src="docs/images/app-screen.png" alt="Gateway app showing port, user and listening addresses" width="360"><br><sub>The app: credentials and every address the API listens on (redacted)</sub></td>
<td align="center" width="50%"><img src="docs/images/notifications.png" alt="Gateway foreground notification next to a received SMS" width="360"><br><sub>Foreground service running, and a real SMS from a phone arriving on the eSIM</sub></td>
</tr>
</table>

Real responses from that session. Only credentials and phone numbers are redacted.
The outgoing test went from API call to carrier delivery report in **3.3 seconds**.

```console
$ curl http://<tailscale-ip>:8080/health
{"status":"pass","uptimeMs":15079,"version":"0.1.0"}

$ curl -u sms:$PASSWORD http://<tailscale-ip>:8080/inbox     # multipart, Unicode carrier SMS
[{"id":"1a2a149aa760001","phoneNumber":"Wintel","receivedAt":1798052642000,
  "message":"Quý khách vừa nhận được ưu đãi: Trải nghiệm 4G không giới hạn, áp dụng đến hết chu kỳ đầu của gói cước. Ưu đãi sẽ tự động kích hoạt khi Quý khách dùng hết dung lượng tốc độ cao của gói chính. Trân trọng."}]

$ curl -u sms:$PASSWORD -X POST http://<tailscale-ip>:8080/message \
    -d '{"textMessage":{"text":"test"},"phoneNumbers":["+84000000000"]}'   # before the eSIM was added
{"id":"1a2a13ccd630000","state":"Failed","recipients":[{"phoneNumber":"+84000000000","state":"Failed","error":"no SIM card"}],...}

$ curl -u sms:$PASSWORD -X POST http://<tailscale-ip>:8080/message \
    -d '{"textMessage":{"text":"Test tu Rust SMS Gateway"},"phoneNumbers":["+84•••••••••"]}'
{"id":"1a2a1c0ec370001","state":"Pending","recipients":[{"phoneNumber":"+84•••••••••","state":"Pending"}],...}

$ curl -u sms:$PASSWORD http://<tailscale-ip>:8080/message/1a2a1c0ec370001       # 5 s later
{"id":"1a2a1c0ec370001","state":"Delivered","recipients":[{"phoneNumber":"+84•••••••••","state":"Delivered"}],...}
```

```text
I smsgw : HTTP API listening on 0.0.0.0:8080
I smsgw : received SMS 1a2a149aa760001 from Wintel
I smsgw : received SMS 1a2a14bec140004 from +84•••••••••
I smsgw : queued message 1a2a1c0ec370001                          # 14:15:04.888
I smsgw : handed 1a2a1c0ec370001:0 to SmsManager (1 part(s))      # 14:15:04.978
I smsgw : status 1a2a1c0ec370001:0 -> Sent                        # 14:15:05.705
I smsgw : status 1a2a1c0ec370001:0 -> Delivered                   # 14:15:08.199
```

**Webhook on an incoming SMS.** A webhook pointing at a small HTTP receiver on the
laptop, reached over Tailscale. The POST left the phone 70 ms after the SMS arrived.

```console
$ curl -u sms:$PASSWORD -X POST http://<tailscale-ip>:8080/webhooks \
    -d '{"event":"sms:received","url":"http://<laptop-tailscale-ip>:18765/sms"}'
{"event":"sms:received","id":"1a2a2feda750002","url":"http://<laptop-tailscale-ip>:18765/sms"}
```

```text
I smsgw : received SMS 1a2a3050cb60003 from +84•••••••••                 # 20:09:06.870
I smsgw : webhook http://<laptop-tailscale-ip>:18765/sms -> 200         # 20:09:06.940
```

What the laptop received (`User-Agent: rust-sms-gateway`, `Content-Type: application/json`):

```json
{"event":"sms:received","id":"1a2a3050cb60004",
 "payload":{"message":"Test from iPhone 16 Pro Max","messageId":"1a2a3050cb60003",
            "phoneNumber":"+84•••••••••","receivedAt":1798031346869}}
```

**Persistence across an app kill (v0.2.0).** The gateway sent an SMS to its own
eSIM number: sent, delivered, received and forwarded to the webhook in 1.5 s. Then
`adb shell am force-stop` killed the app, and after a relaunch everything was still
there:

```text
I smsgw : queued message 1a2a5c0ece90000                       # 08:53:33.930
I smsgw : status 1a2a5c0ece90000:0 -> Delivered                # 08:53:35.312
I smsgw : received SMS 1a2a5c0f2bf0001 from +84•••••••••       # 08:53:35.423
I smsgw : webhook http://<laptop-tailscale-ip>:18765/sms -> 200 # 08:53:35.449
```

```console
$ adb shell am force-stop dev.rustsms.gateway && adb shell am start -n dev.rustsms.gateway/.MainActivity
$ curl -u sms:$PASSWORD http://<tailscale-ip>:8080/message/1a2a5c0ece90000
{"id":"1a2a5c0ece90000","state":"Delivered","recipients":[{"phoneNumber":"+84•••••••••","state":"Delivered"}],...}
$ curl -i -u sms:$PASSWORD http://<tailscale-ip>:8080/inbox
X-Total-Count: 1
[{"id":"1a2a5c0f2bf0001","message":"Rust SMS Gateway v0.2.0 persistence test","phoneNumber":"+84•••••••••",...}]
$ curl -u sms:$PASSWORD http://<tailscale-ip>:8080/webhooks       # registered before the kill
[{"event":"sms:received","id":"1a2a5c0bbf00000","url":"http://<laptop-tailscale-ip>:18765/sms"}]
```

### Tested devices

| Device | Android | SIM | API | Receive SMS | Send SMS | Webhooks |
|---|---|---|---|---|---|---|
| Samsung Galaxy Z Flip4 (SM-F721B) | 16 | eSIM, Wintel / VinaPhone LTE | ✅ | ✅ carrier and person-to-person, multipart, Vietnamese | ✅ delivered to a phone on another network in 3.3 s (delivery report received) | ✅ `sms:received` POST in 70 ms |
| ASUS ROG Phone 5 (ASUS_I005DA) | 13 | none | ✅ | n/a | fails fast without a SIM ✅ | API only (no SMS to trigger one) |

### Lessons from the field

- **eSIM activation fails with `SLPA_E_NETWORK_TEMPORARY_FAILURE`.** If the phone runs
  Tailscale with *Use Tailscale DNS* on, the eSIM download server may not resolve
  (`UnknownHostException` in logcat). Turn off *Use Tailscale DNS* while activating;
  the tunnel itself can stay up. The activation code is not consumed by this failure.
- **The carrier's SMS timestamps are unreliable.** The SMSC timestamp in incoming PDUs
  was ~14 h off on this MVNO, so `receivedAt` uses the phone's clock.
- **Check the main balance, not just the data bundle.** Data-centric prepaid plans
  (like the one tested) usually bill outgoing SMS to the main balance, which may be 0
  even though the plan is active.
- **The phone must be unlocked once after a reboot** before Android will run a newly
  installed app. After that, the gateway starts on boot by itself.

## 🚀 Quick start

### Prerequisites

- An Android 8.0+ phone (arm64) with a SIM card and USB debugging enabled
- [Rust](https://rustup.rs) with the Android target: `rustup target add aarch64-linux-android`
- Android SDK with **build-tools 35.0.0**, **platform android-33** and an **NDK**
  (all installable from Android Studio's SDK Manager)
- JDK 11+ (Android Studio's bundled JBR is picked up automatically)
- Python 3 and `bash` (Git Bash on Windows)

### Build, install, run

```bash
git clone https://github.com/realitechteam/rust-android-sms-gateway.git
cd rust-android-sms-gateway

./build.sh install      # cargo → javac → d8 → aapt2 → zipalign → apksigner → adb install
./setup-device.sh       # grant permissions, disable battery killing, start, smoke-test /health
```

Open **Rust SMS Gateway** on the phone. It shows the port, the username (`sms`), a
randomly generated password and the phone's LAN addresses.

> [!NOTE]
> After a reboot, Android runs no newly installed app until the phone has been
> unlocked once. After that first unlock the gateway starts at boot by itself.

<details>
<summary>Build configuration (environment variables)</summary>

| Variable | Default |
|---|---|
| `ANDROID_HOME` | Platform-standard SDK location |
| `ANDROID_NDK_HOME` | Newest NDK under `$ANDROID_HOME/ndk` |
| `BUILD_TOOLS` | `35.0.0` |
| `JAVA_HOME` | Android Studio's bundled JBR, if `JAVA_HOME` is missing or older than 11 |
| `KEYSTORE` | `~/.android/debug.keystore` (created if missing) |
| `LOCAL_PORT` | `18080` (used by `setup-device.sh` for `adb forward`) |

</details>

## 📖 API

Base URL: `http://<phone-ip>:8080`. Every endpoint except `/health` requires
HTTP Basic auth. `/messages` works as an alias of `/message`.

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness check (no auth) |
| `POST` | `/message` | Queue an SMS to 1–50 recipients |
| `GET` | `/message` | Sent messages, newest first (filters below) |
| `GET` | `/message/{id}` | One message with per-recipient state |
| `DELETE` | `/message/{id}` | Delete a message from history |
| `GET` | `/inbox` | Received SMS, newest first (filters below) |
| `DELETE` | `/inbox/{id}` | Delete a received SMS |
| `GET` | `/webhooks` | List webhooks (with their signing secrets) |
| `POST` | `/webhooks` | Register a webhook |
| `DELETE` | `/webhooks/{id}` | Remove a webhook and its pending deliveries |
| `GET` | `/notifications` | Captured app notifications, newest first (`package`, `from`, `to`, paging) |
| `DELETE` | `/notifications/{id}` | Delete a captured notification |
| `GET` | `/settings` | Current settings (the notification allowlist) |
| `PUT` | `/settings` | Change settings, e.g. `{"notificationApps":["com.mbmobile"]}` |

### Send a message

```http
POST /message
Content-Type: application/json

{ "textMessage": { "text": "Hello from Rust" }, "phoneNumbers": ["+15551234567"] }
```

The older capcom6 shape `{"message": "...", "phoneNumbers": [...]}` is also accepted.

```json
{
  "id": "1a298e36ab30000",
  "state": "Pending",
  "text": "Hello from Rust",
  "recipients": [{ "phoneNumber": "+15551234567", "state": "Pending" }],
  "createdAt": 1797861370547
}
```

### Listing, filtering and paging

`GET /message` and `GET /inbox` return a JSON array, newest first, and put the total
number of matches in the `X-Total-Count` header.

| Param | Applies to | Meaning |
|---|---|---|
| `limit` | both | Page size, 1–500 (default 50) |
| `offset` | both | Entries to skip (default 0) |
| `from`, `to` | both | Time range in Unix milliseconds, inclusive (`createdAt` / `receivedAt`) |
| `state` | `/message` | `Pending`, `Processed`, `Sent`, `Delivered` or `Failed` |
| `phoneNumber` | `/inbox` | Exact sender, e.g. `+15557654321` (`+` may be sent unencoded) |

```bash
# failed messages from the last 24 h
curl -u sms:$PASSWORD "http://<phone-ip>:8080/message?state=Failed&from=$(( ($(date +%s) - 86400) * 1000 ))"
# second page of SMS from one sender
curl -u sms:$PASSWORD "http://<phone-ip>:8080/inbox?phoneNumber=+15557654321&limit=20&offset=20"
```

### Message states

| State | Meaning |
|---|---|
| `Pending` | Accepted by the API, waiting to be handed to Android |
| `Processed` | Handed to `SmsManager` |
| `Sent` | The carrier accepted every part |
| `Delivered` | The carrier sent back a delivery report (if your carrier supports it) |
| `Failed` | See `error`: e.g. `no SIM card`, `no service (no SIM / no signal)`, `timeout: no sent report from Android` |

The message-level `state` is the slowest recipient that has not failed, or `Failed`
if every recipient failed.

### Webhooks

```bash
curl -u sms:$PASSWORD -X POST http://<phone-ip>:8080/webhooks \
  -H 'Content-Type: application/json' \
  -d '{"url":"http://192.168.1.10:9000/sms","event":"sms:received"}'
```

Events: `sms:received` (default) and `notification:received`. The response includes
the webhook's `secret`. For every received SMS, the gateway sends a POST like this:

```json
{
  "id": "1a298e189e00001",
  "event": "sms:received",
  "payload": {
    "messageId": "1a298e189e00002",
    "phoneNumber": "+15557654321",
    "message": "STOP",
    "receivedAt": 1797861243240
  }
}
```

**Signatures.** Each POST has `X-Timestamp` (Unix seconds) and
`X-Signature` = hex(HMAC-SHA256(secret, body + timestamp)), the same scheme as
capcom6. Verify it before trusting the payload:

```python
import hmac, hashlib
good = hmac.new(secret.encode(), body + ts.encode(), hashlib.sha256).hexdigest()
assert hmac.compare_digest(good, request.headers["X-Signature"])
```

Reject timestamps that are too old to stop replays, and use the event `id` to drop
duplicates: a delivery can arrive twice if your server answered after the timeout.

**Retries.** Deliveries live in SQLite. Anything other than a `2xx` answer is
retried after 10 s, then 20 s, 40 s and so on, 13 attempts in all (the last about
11 hours after the event), even across app restarts.

### Bank-app notifications

Lets a shop's phone report incoming transfers without sharing any bank password: the
banking app shows its usual "money received" notification, and the gateway forwards
it to your server.

1. Grant **Notification access** to Rust SMS Gateway: tap the line on the app screen,
   or `adb shell cmd notification allow_listener dev.rustsms.gateway/.BankNotificationListener`.
   On Android 13+, a sideloaded app may need *App info → ⋮ → Allow restricted
   settings* first.
2. Check the allowlist with `GET /settings`. The defaults are best-known package names
   of common Vietnamese banking apps; confirm yours with
   `adb shell pm list packages | grep -i <bank>` and change the list with `PUT /settings`.
3. Register a `notification:received` webhook:

```json
{
  "id": "1a2a655b2f00002",
  "event": "notification:received",
  "payload": {
    "notificationId": "1a2a655b2ee0001",
    "package": "com.mbmobile",
    "title": "<notification title>",
    "text": "<notification text, e.g. amount and transfer description>",
    "postedAt": 1798086963703,
    "receivedAt": 1798086963950
  }
}
```

The gateway does not parse amounts or order codes yet: each bank formats its
notifications differently, and some only say "new transaction". Match on your
server, and never mark an order paid on a partial match.

### Errors

Errors are JSON `{"message": "..."}` with `400` (validation), `401` (auth),
`404` (not found) or `500` (database error, details in logcat).

### Storage and restarts

Everything is stored in `smsgw.db` (SQLite, WAL mode) in the app's
**device-protected** storage. The gateway starts before the first unlock after a
reboot, and only device-protected storage is readable then, so the database has to
live there.

- **Nothing an API call acknowledged is lost.** A message is written to the database
  before it is handed to Android.
- **No double sends.** If the app stops before Android takes a message, that
  recipient becomes `Failed` with `interrupted: gateway restarted before sending`
  on the next start. It is not resent, because a resend could deliver a billed SMS
  twice. Resend it yourself if you need to.
- **Retention.** Messages and inbox entries older than 30 days are deleted. The
  check runs every hour.
- **Corruption.** If the database can't be opened, it is renamed to
  `smsgw.corrupt-<timestamp>` and a new one is created, so the gateway keeps
  running.

## 🔒 Security

- The API is **plain HTTP on your LAN**. Don't port-forward it to the internet. For
  remote access, put it behind [Tailscale](https://tailscale.com) or a
  [Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/).
- The password is generated with `SecureRandom` on first launch, stored in
  device-protected app storage, and compared in constant time.
- Message history and the inbox are stored in **device-protected** storage (see
  [Storage and restarts](#storage-and-restarts)). That storage is encrypted with a
  device key, not your screen-lock PIN, so it is protected less than ordinary app
  data. Use the retention period and `DELETE` endpoints if that matters to you.
- Anyone with the credentials can send SMS **billed to your SIM**. Treat them like an
  API key.

## ⚠️ Limitations

This is an early project. Known gaps:

- Retention is fixed at 30 days (no settings endpoint yet).
- A sent/delivered report that arrives while the app is not running is dropped.
- Webhooks support `http://` only (no TLS). Use a private network (Tailscale) or
  verify the signature.
- Notification text is forwarded as-is; no per-bank parsing yet.
- Only `arm64-v8a` is built.
- Uses the default SIM on dual-SIM phones.
- Carriers may rate-limit or block SIMs that send bulk traffic. Check your plan's
  terms.

## 🗺️ Roadmap

- [x] Persistent storage (SQLite) for messages, inbox and webhooks
- [x] Webhook retries and signed payloads
- [x] Bank-app notification capture (`notification:received`)
- [ ] Per-bank parsers and a `payment:received` event
- [ ] HTTPS webhooks
- [ ] SIM slot selection for dual-SIM phones
- [ ] `sms:sent` / `sms:delivered` / `sms:failed` webhook events
- [ ] Prebuilt, release-signed APKs on GitHub Releases

## 📁 Project layout

```
.
├── rust/                 # Rust core (cdylib loaded via JNI)
│   └── src/
│       ├── lib.rs        # HTTP API, queue, state machine, webhooks, watchdog, JNI
│       └── store.rs      # SQLite persistence: schema, migrations, queries, retention
├── android/
│   ├── AndroidManifest.xml
│   └── src/dev/rustsms/gateway/
│       ├── GatewayService.java     # foreground service, SmsManager bridge
│       ├── SmsStatusReceiver.java  # sent / delivered reports
│       ├── SmsReceiver.java        # incoming SMS
│       ├── BankNotificationListener.java  # allowlisted app notifications
│       ├── BootReceiver.java       # start on (locked) boot
│       └── MainActivity.java       # permissions + connection info
├── build.sh              # Gradle-free APK build
└── setup-device.sh       # one-shot device setup + smoke test
```

## 🤝 Contributing

Issues and pull requests are welcome. Before opening a PR, run:

```bash
(cd rust && cargo test && cargo clippy --target aarch64-linux-android)
./build.sh
```

## 🙏 Acknowledgements

- [capcom6/android-sms-gateway](https://github.com/capcom6/android-sms-gateway): the
  original idea and the API shape this project follows.
- [jni-rs](https://github.com/jni-rs/jni-rs) and
  [tiny-http](https://github.com/tiny-http/tiny-http).

## 📄 License

[MIT](LICENSE)
