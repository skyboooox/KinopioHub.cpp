#!/bin/zsh

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build-codex-stage7-dev}"
JS_REPO="${KINOPIO_JS_REPO:-/Users/skybox/Documents/GitHub/KinopioHub.JS}"
TIMEOUT_MS="${KINOPIO_INTEROP_TIMEOUT_MS:-8000}"
COMMON_SERVER_CSV="${KINOPIO_NATS_URLS:-}"
CPP_SERVER_CSV="${KINOPIO_CPP_NATS_URLS:-${COMMON_SERVER_CSV:-tls://home.skyboooox.com:14222,tls://hf.skyboooox.com:14222,tls://hub.skyboooox.com:14222}}"
JS_SERVER_CSV="${KINOPIO_JS_NATS_URLS:-${COMMON_SERVER_CSV:-wss://home.skyboooox.com:55588,wss://hf.skyboooox.com:55588,wss://hub.skyboooox.com:55588}}"
CPP_FIXTURE="$BUILD_DIR/interop_fixture_example"
JS_RUNNER="$ROOT_DIR/scripts/js_interop_runner.mjs"
JS_DIAGNOSTIC="$ROOT_DIR/scripts/js_transport_diagnostic.mjs"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/kinopio-stage7.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

configure_example() {
  cmake -S "$ROOT_DIR" -B "$BUILD_DIR" \
    -DBUILD_TESTING=OFF \
    -DKINOPIO_ENABLE_INSTALL=OFF \
    -DKINOPIO_BUILD_EXAMPLES=ON \
    -DKINOPIO_BUILD_LEAF_RUNTIME=ON
  cmake --build "$BUILD_DIR" --target interop_fixture_example
}

run_cpp() {
  local mode="$1"
  shift
  if [[ "$mode" == "default" ]]; then
    env \
      KINOPIO_NATS_URLS="$CPP_SERVER_CSV" \
      KINOPIO_INTEROP_TIMEOUT_MS="$TIMEOUT_MS" \
      "$CPP_FIXTURE" "$@"
  else
    env \
      KINOPIO_NATS_URLS="$CPP_SERVER_CSV" \
      KINOPIO_SERVER_SELECTION_MODE="$mode" \
      KINOPIO_INTEROP_TIMEOUT_MS="$TIMEOUT_MS" \
      "$CPP_FIXTURE" "$@"
  fi
}

run_js() {
  local mode="$1"
  shift
  if [[ "$mode" == "default" ]]; then
    env \
      KINOPIO_JS_REPO="$JS_REPO" \
      KINOPIO_NATS_URLS="$JS_SERVER_CSV" \
      KINOPIO_INTEROP_TIMEOUT_MS="$TIMEOUT_MS" \
      node "$JS_RUNNER" "$@"
  else
    env \
      KINOPIO_JS_REPO="$JS_REPO" \
      KINOPIO_NATS_URLS="$JS_SERVER_CSV" \
      KINOPIO_SERVER_SELECTION_MODE="$mode" \
      KINOPIO_INTEROP_TIMEOUT_MS="$TIMEOUT_MS" \
      node "$JS_RUNNER" "$@"
  fi
}

section() {
  echo
  echo "### $1"
}

configure_example

section "TLS Handshake Probe"
python3 - <<'PY'
import json, socket, ssl
hosts=[("home.skyboooox.com",14222),("hf.skyboooox.com",14222),("hub.skyboooox.com",14222)]
for host, port in hosts:
    try:
        raw = socket.create_connection((host, port), timeout=5)
        ctx = ssl.create_default_context()
        with ctx.wrap_socket(raw, server_hostname=host) as s:
            cert = s.getpeercert()
            print(json.dumps({
                "host": host,
                "port": port,
                "ok": True,
                "cipher": s.cipher()[0] if s.cipher() else None,
                "subject": cert.get("subject"),
            }))
    except Exception as error:
        print(json.dumps({
            "host": host,
            "port": port,
            "ok": False,
            "error": str(error),
        }))
PY

section "C++ Connection Modes"
for mode in default ordered random latency; do
  echo "# cpp mode=$mode"
  run_cpp "$mode" connect || true
done

section "JS Connection Modes"
js_connect_ok=1
for mode in default ordered random latency; do
  echo "# js mode=$mode"
  if ! run_js "$mode" connect; then
    js_connect_ok=0
  fi
done

if [[ "$js_connect_ok" -ne 1 ]]; then
  section "JS Transport Diagnostic"
  env \
    KINOPIO_JS_REPO="$JS_REPO" \
    KINOPIO_NATS_URLS="$JS_SERVER_CSV" \
    node "$JS_DIAGNOSTIC" || true

  section "Cross-Language Cases"
  echo '{"ok":false,"skipped":true,"reason":"JS fixed-server connect failed; cross-language cases not attempted"}'
  exit 0
fi

scope_base="stage7_$(date +%s)"

section "Cross-Language Mode Smoke"
for mode in default ordered random latency; do
  smoke_scope="${scope_base}_mode_${mode}"
  echo "# mode=$mode"
  run_cpp "$mode" sub-once "${smoke_scope}" js_to_cpp 8000 > "$TMP_DIR/mode_${mode}_cpp_sub.json" &
  cpp_mode_sub_pid=$!
  sleep 1
  run_js "$mode" pub "${smoke_scope}" js_to_cpp json "{\"mode\":\"$mode\",\"from\":\"js\"}"
  wait "$cpp_mode_sub_pid"
  cat "$TMP_DIR/mode_${mode}_cpp_sub.json"
done

section "Cross-Language Publish/Subscribe"
run_cpp latency sub-once "${scope_base}_pubsub" cxx_from_js 8000 > "$TMP_DIR/cpp_sub.json" &
cpp_sub_pid=$!
sleep 1
run_js latency pub "${scope_base}_pubsub" cxx_from_js json '{"from":"js","kind":"json","value":1}'
wait "$cpp_sub_pid"
cat "$TMP_DIR/cpp_sub.json"

run_js latency sub-once "${scope_base}_pubsub" js_from_cxx 8000 > "$TMP_DIR/js_sub.json" &
js_sub_pid=$!
sleep 1
run_cpp latency pub "${scope_base}_pubsub" js_from_cxx string "hello-from-cpp"
wait "$js_sub_pid"
cat "$TMP_DIR/js_sub.json"

section "Cross-Language Request/Reply"
run_cpp latency serve-once "${scope_base}_req" cxx_service json '{"handledBy":"cpp","ok":true}' > "$TMP_DIR/cpp_serve.json" &
cpp_serve_pid=$!
sleep 1
run_js latency req "${scope_base}_req" cxx_service json '{"from":"js","op":"request"}'
wait "$cpp_serve_pid"
cat "$TMP_DIR/cpp_serve.json"

run_js latency serve-once "${scope_base}_req" js_service json '{"handledBy":"js","ok":true}' > "$TMP_DIR/js_serve.json" &
js_serve_pid=$!
sleep 1
run_cpp latency req "${scope_base}_req" js_service json '{"from":"cpp","op":"request"}'
wait "$js_serve_pid"
cat "$TMP_DIR/js_serve.json"

section "Service Error Shape"
run_cpp latency serve-error-once "${scope_base}_req" cxx_error "cpp service failure" > "$TMP_DIR/cpp_error_serve.json" &
cpp_error_pid=$!
sleep 1
run_js latency req "${scope_base}_req" cxx_error json '{"from":"js","op":"error-shape"}'
wait "$cpp_error_pid"
cat "$TMP_DIR/cpp_error_serve.json"

section "Value Tracking"
run_cpp latency value-wait "${scope_base}_value" cxx_value 8000 > "$TMP_DIR/cpp_value.json" &
cpp_value_pid=$!
sleep 1
run_js latency pub "${scope_base}_value" cxx_value string "value-from-js"
wait "$cpp_value_pid"
cat "$TMP_DIR/cpp_value.json"

run_js latency value-wait "${scope_base}_value" js_value 8000 > "$TMP_DIR/js_value.json" &
js_value_pid=$!
sleep 1
run_cpp latency pub "${scope_base}_value" js_value json '{"from":"cpp","kind":"value"}'
wait "$js_value_pid"
cat "$TMP_DIR/js_value.json"
