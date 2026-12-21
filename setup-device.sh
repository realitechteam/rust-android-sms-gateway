#!/usr/bin/env bash
# Grants permissions, disables battery killing, starts the gateway, forwards port 8080
# to this PC and runs a smoke test. Phone must be unlocked at least once since boot.
set -euo pipefail
P=dev.rustsms.gateway
for p in SEND_SMS RECEIVE_SMS POST_NOTIFICATIONS; do adb shell pm grant $P android.permission.$p; done
adb shell dumpsys deviceidle whitelist +$P >/dev/null
adb shell cmd appops set $P RUN_ANY_IN_BACKGROUND allow
adb shell am start -n $P/.MainActivity >/dev/null
sleep 2
LOCAL_PORT="${LOCAL_PORT:-18080}"
adb forward tcp:$LOCAL_PORT tcp:8080 >/dev/null
echo "--- health"; curl -s http://127.0.0.1:$LOCAL_PORT/health; echo
echo "--- logcat"; adb logcat -d -s smsgw:* | tail -5
echo "Credentials are shown in the app (user 'sms' + random password)."
