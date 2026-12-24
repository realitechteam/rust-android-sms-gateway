#!/usr/bin/env bash
# Builds the APK without Gradle: cargo -> javac -> d8 -> aapt2 -> zipalign -> apksigner.
# Usage: ./build.sh [install]
#
# Environment overrides:
#   ANDROID_HOME      Android SDK        (default: platform-standard location)
#   ANDROID_NDK_HOME  Android NDK        (default: newest under $ANDROID_HOME/ndk)
#   BUILD_TOOLS       build-tools version (default: 35.0.0)
#   JAVA_HOME         JDK 11+            (default: Android Studio's bundled JBR)
#   KEYSTORE          signing keystore   (default: ~/.android/debug.keystore, created if missing)
set -euo pipefail
cd "$(dirname "$0")"

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) OS=windows; EXE=.exe; BAT=.bat; CMD=.cmd
    SDK_DEFAULT="$LOCALAPPDATA/Android/Sdk"; JBR_DEFAULT="/c/Program Files/Android/Android Studio/jbr"
    NDK_HOST=windows-x86_64 ;;
  Darwin) OS=mac; EXE=; BAT=; CMD=
    SDK_DEFAULT="$HOME/Library/Android/sdk"; JBR_DEFAULT="/Applications/Android Studio.app/Contents/jbr/Contents/Home"
    NDK_HOST=darwin-x86_64 ;;
  *) OS=linux; EXE=; BAT=; CMD=
    SDK_DEFAULT="$HOME/Android/Sdk"; JBR_DEFAULT="/opt/android-studio/jbr"
    NDK_HOST=linux-x86_64 ;;
esac

SDK="${ANDROID_HOME:-$SDK_DEFAULT}"
NDK="${ANDROID_NDK_HOME:-$(ls -d "$SDK"/ndk/* 2>/dev/null | sort -V | tail -1)}"
BT="$SDK/build-tools/${BUILD_TOOLS:-35.0.0}"
PLATFORM_JAR="$SDK/platforms/android-33/android.jar"
export JAVA_HOME="${JAVA_HOME:-$JBR_DEFAULT}"
# d8 needs JDK 11+; fall back to Android Studio's bundled JBR if JAVA_HOME is older or a JRE.
if ! "$JAVA_HOME/bin/javac" --release 11 -version >/dev/null 2>&1; then export JAVA_HOME="$JBR_DEFAULT"; fi
export PATH="$JAVA_HOME/bin:$PATH"
KEYSTORE="${KEYSTORE:-$HOME/.android/debug.keystore}"
OUT=build
PY=""; for c in python3 python py; do if command -v "$c" >/dev/null && "$c" -c "" 2>/dev/null; then PY="$c"; break; fi; done
[[ -n "$PY" ]] || { echo "error: python 3 is required" >&2; exit 1; }

for f in "$NDK" "$BT" "$PLATFORM_JAR" "$JAVA_HOME/bin/javac$EXE"; do
  [[ -e "$f" ]] || { echo "error: not found: $f (see env overrides at the top of build.sh)" >&2; exit 1; }
done

# App version comes from rust/Cargo.toml (0.2.0 -> versionCode 200).
VERSION="$(sed -n 's/^version = "\(.*\)"/\1/p' rust/Cargo.toml | head -1)"
IFS=. read -r V_MAJ V_MIN V_PAT <<<"$VERSION"
VERSION_CODE=$((V_MAJ * 10000 + V_MIN * 100 + V_PAT))

NDK_BIN="$NDK/toolchains/llvm/prebuilt/$NDK_HOST/bin"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$NDK_BIN/aarch64-linux-android33-clang$CMD"
# C compiler for bundled SQLite (rusqlite). Plain clang + --target avoids the
# .cmd wrapper, which the cc crate cannot always run on Windows.
export CC_aarch64_linux_android="$NDK_BIN/clang$EXE"
export AR_aarch64_linux_android="$NDK_BIN/llvm-ar$EXE"
export CFLAGS_aarch64_linux_android="--target=aarch64-linux-android33"

if [[ ! -f "$KEYSTORE" ]]; then
  mkdir -p "$(dirname "$KEYSTORE")"
  keytool -genkeypair -keystore "$KEYSTORE" -alias androiddebugkey -storepass android -keypass android \
    -keyalg RSA -keysize 2048 -validity 10000 -dname "CN=Android Debug,O=Android,C=US"
fi

rm -rf "$OUT" && mkdir -p "$OUT/classes" "$OUT/dex" "$OUT/lib/arm64-v8a"

echo "==> Rust core (aarch64-linux-android)"
(cd rust && cargo build --release --target aarch64-linux-android)
cp rust/target/aarch64-linux-android/release/libsmsgw.so "$OUT/lib/arm64-v8a/"

echo "==> Java shell"
javac --release 11 -encoding UTF-8 -classpath "$PLATFORM_JAR" -d "$OUT/classes" \
  $(find android/src -name '*.java')

echo "==> dex"
"$BT/d8$BAT" --release --min-api 26 --lib "$PLATFORM_JAR" --output "$OUT/dex" \
  $(find "$OUT/classes" -name '*.class')

echo "==> manifest + package"
"$BT/aapt2$EXE" link -o "$OUT/base.apk" -I "$PLATFORM_JAR" \
  --manifest android/AndroidManifest.xml \
  --min-sdk-version 26 --target-sdk-version 33 \
  --version-code "$VERSION_CODE" --version-name "$VERSION"

"$PY" - "$OUT" <<'EOF'
import sys, zipfile, os
out = sys.argv[1]
with zipfile.ZipFile(os.path.join(out, "base.apk"), "a", zipfile.ZIP_DEFLATED) as z:
    z.write(os.path.join(out, "dex", "classes.dex"), "classes.dex")
    z.write(os.path.join(out, "lib", "arm64-v8a", "libsmsgw.so"), "lib/arm64-v8a/libsmsgw.so")
EOF

"$BT/zipalign$EXE" -p -f 4 "$OUT/base.apk" "$OUT/aligned.apk"
"$BT/apksigner$BAT" sign --ks "$KEYSTORE" --ks-pass pass:android --key-pass pass:android \
  --out "$OUT/rust-sms-gateway.apk" "$OUT/aligned.apk"
ls -la "$OUT/rust-sms-gateway.apk"

if [[ "${1:-}" == "install" ]]; then
  echo "==> install"
  adb install -r "$OUT/rust-sms-gateway.apk"
fi
