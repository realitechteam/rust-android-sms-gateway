<div align="center">

# 📨 rust-android-sms-gateway

**Turn a spare Android phone into a self-hosted SMS gateway with a REST API.**
The core runs in Rust; a ~300-line Java layer covers what only the Android framework can do.

[![CI](https://github.com/realitechteam/rust-android-sms-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/realitechteam/rust-android-sms-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Rust](https://img.shields.io/badge/core-Rust-orange?logo=rust)
![Android](https://img.shields.io/badge/Android-8.0%2B-3DDC84?logo=android&logoColor=white)
![APK size](https://img.shields.io/badge/APK-~300%20KB-informational)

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
- **Long messages**: messages are split into parts and re-joined automatically.
- **Survives reboots**: direct-boot aware, so the gateway starts again after a power
  cut, before anyone unlocks the phone.
- **Fails fast and loud**: no SIM, no service or a stuck radio show up as `Failed`
  with a reason. Nothing stays `Pending` silently: a watchdog fails anything without
  a carrier report after 5 minutes.
- **Tiny footprint**: ~300 KB APK, no Gradle and no AndroidX. The whole build is one
  shell script.
- **Capcom6-style API**: request and response shapes follow the original project,
  so many existing clients need only small changes.

## 🏗️ How it works

```mermaid
flowchart LR
    C[Your app / curl] -- HTTP + Basic auth --> R
    subgraph Phone["Android phone"]
        R["Rust core (libsmsgw.so)<br/>HTTP server · queue · state<br/>inbox · webhooks · watchdog"]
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
| `libsmsgw.so` (arm64, release, LTO, stripped) | ~530 KB |
| APK (Rust lib + dex + manifest) | ~300 KB |
| Memory on device (PSS, mostly the Android runtime baseline) | ~38 MB |

*Measured on an ASUS ROG Phone 5, Android 13.*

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
HTTP Basic auth.

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness check (no auth) |
| `POST` | `/message` | Queue an SMS to 1–50 recipients |
| `GET` | `/message` | The 50 most recent messages |
| `GET` | `/message/{id}` | One message with per-recipient state |
| `GET` | `/inbox` | Received SMS, newest first |
| `GET` | `/webhooks` | List webhooks |
| `POST` | `/webhooks` | Register a webhook |
| `DELETE` | `/webhooks/{id}` | Remove a webhook |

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

For every received SMS, the gateway sends a POST like this:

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

### Errors

Errors are JSON `{"message": "..."}` with `400` (validation), `401` (auth) or
`404` (not found).

## 🔒 Security

- The API is **plain HTTP on your LAN**. Don't port-forward it to the internet. For
  remote access, put it behind [Tailscale](https://tailscale.com) or a
  [Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/).
- The password is generated with `SecureRandom` on first launch, stored in
  device-protected app storage, and compared in constant time.
- Anyone with the credentials can send SMS **billed to your SIM**. Treat them like an
  API key.

## ⚠️ Limitations

This is an early project. Known gaps:

- Messages, inbox and webhooks live **in memory**: restarting the app clears them.
- Webhooks support `http://` only (no TLS) and are not retried.
- Only `arm64-v8a` is built.
- Uses the default SIM on dual-SIM phones.
- Carriers may rate-limit or block SIMs that send bulk traffic. Check your plan's
  terms.

## 🗺️ Roadmap

- [ ] Persistent storage (SQLite) for messages and inbox
- [ ] Webhook retries, HTTPS and signed payloads
- [ ] SIM slot selection for dual-SIM phones
- [ ] `sms:sent` / `sms:delivered` / `sms:failed` webhook events
- [ ] Prebuilt, release-signed APKs on GitHub Releases

## 📁 Project layout

```
.
├── rust/                 # Rust core (cdylib loaded via JNI)
│   └── src/lib.rs        # HTTP API, queue, state machine, inbox, webhooks, watchdog
├── android/
│   ├── AndroidManifest.xml
│   └── src/dev/rustsms/gateway/
│       ├── GatewayService.java     # foreground service, SmsManager bridge
│       ├── SmsStatusReceiver.java  # sent / delivered reports
│       ├── SmsReceiver.java        # incoming SMS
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
