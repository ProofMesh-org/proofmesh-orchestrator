#!/usr/bin/env bash
# Local acceptance only. No production credentials or persistent Host are needed.
set -euo pipefail
if [[ $# != 3 || $EUID == 0 || $(uname -s) != Linux ]]; then
  echo "Usage (non-root Linux): PMEV_TEST_LEAN=/private/lean-4.36.0 bash $0 HOST WEB EDGE" >&2
  exit 2
fi
ulimit -c 0
: "${PMEV_TEST_LEAN:?Set the path to a private copy of the Lean 4.36.0 toolchain}"
PMEV_TEST_LEAN=$(realpath -e "$PMEV_TEST_LEAN")
export PMEV_TEST_LEAN
export PATH="$PMEV_TEST_LEAN/bin:$PATH"
export PMEV_TEST_ORCHESTRATOR
PMEV_TEST_ORCHESTRATOR=$(cd "$(dirname "$0")/../.." && pwd -P)
host=$(cd "$1" && pwd -P)
web=$(cd "$2" && pwd -P)
edge=$(cd "$3" && pwd -P)
for cmd in pg_virtualenv createdb cargo python3 npm node; do
  command -v "$cmd" >/dev/null || { echo "Missing $cmd" >&2; exit 2; }
done
"$PMEV_TEST_LEAN/bin/lean" --version | grep -F 'version 4.36.0'
for path in "$host/rust/Cargo.toml" "$web/node_modules/.bin/vitest" "$edge/tools/kproof-export/lean-toolchain"; do
  [[ -f "$path" ]] || { echo "Missing $path (run npm ci in the Web checkout first)" >&2; exit 2; }
done
target=$(realpath -m "${CARGO_TARGET_DIR:-$edge/target/native-relay}")
export CARGO_TARGET_DIR="$target"
export PMEV_TEST_PM_HOST="$target/debug/pm-host"
export PMEV_TEST_WORKER="$target/debug/pmev-worker"
export PMEV_TEST_SERVER="$target/debug/pmev-server"
export PMEV_KPROOF_EXPORT="$edge/tools/kproof-export/.lake/build/bin/kproof-export"
export PMEV_REPLAY="$edge/tools/kproof-export/.lake/build/bin/kproof-replay"

(cd "$web" && npm run build && npm test -- tests/workbench.test.tsx)
cargo build --locked --manifest-path "$host/rust/Cargo.toml" -p pm-host --bin pm-host
cd "$edge"
(cd tools/kproof-export && "$PMEV_TEST_LEAN/bin/lake" build)
cargo build --locked -p pmev-worker -p pmev-server --bins
(cd "$PMEV_TEST_ORCHESTRATOR" && python3 -B -m unittest discover -s tests -p test_member_adapter.py)
# Cargo treats an unmatched filter as success. Require exactly this test.
log=$(mktemp)
trap 'rm -f -- "$log"' EXIT
cargo test --locked -p pmev-server --test full_chain -- --exact pm_host_native_relay --ignored --nocapture | tee "$log"
grep -Fxq 'relay root PREFLIGHT_PASSED' "$log"
grep -Eq '^test result: ok\. 1 passed; 0 failed;' "$log"
